// Assistente de negócios (eventos e patrocínio) no WhatsApp pessoal de um influenciador de sinuca — Z-API. Sem dependências.
// Regras principais:
// - Só entra em conversa de NEGÓCIO (convite pra evento ou patrocínio). Fã, amigo, família: fica quieta.
// - Junta as informações e manda pro influenciador um resumo "mastigado".
// - Quando o influenciador responde a pessoa pelo próprio WhatsApp, ela para nessa conversa pra sempre.
const http = require("http");
const net = require("net");
const tls = require("tls");

const PORT = process.env.PORT || 3000;
const NOME = (process.env.INFLUENCER_NOME || "o influenciador").trim();
const ASSISTENTE = (process.env.ASSISTENTE_NOME || "Rebeca").trim();
const KEY = process.env.OPENAI_API_KEY || "";
const MODELS = (process.env.OPENAI_MODEL || "gpt-6-sol,gpt-5-mini").split(",").map(s => s.trim()).filter(Boolean);
const MODELS_FILTRO = (process.env.OPENAI_MODEL_FILTRO || "gpt-6-luna,gpt-5-mini").split(",").map(s => s.trim()).filter(Boolean);
const AVISAR_FIXO = (process.env.AVISAR_WHATSAPP || "").replace(/\D/g, ""); // número que recebe os resumos (se vazio: o próprio número)
const NUNCA = new Set((process.env.NUNCA_RESPONDER || "").split(/[,;\s]+/).map(x => x.replace(/\D/g, "")).filter(Boolean));
const ATIVO_DESDE = Date.parse(process.env.ATIVO_DESDE || "") || 0;
const ESPERA_MS = Number(process.env.ESPERA_SEGUNDOS || 10) * 1000;
const PRECOS = { 1: process.env.PRECO_MES1 || "", 3: process.env.PRECO_MES3 || "", 6: process.env.PRECO_MES6 || "" };
const temPreco = Object.values(PRECOS).some(Boolean);

// ---------- WhatsApp via Z-API ----------
const ZAPI = { id: (process.env.ZAPI_INSTANCE_ID || "").trim(), token: (process.env.ZAPI_TOKEN || "").trim(), client: (process.env.ZAPI_CLIENT_TOKEN || "").trim(), secret: (process.env.ZAPI_WEBHOOK_SECRET || "").trim() };
const usaZapi = () => !!(ZAPI.id && ZAPI.token);
const enviadosPeloBot = new Set();
let meuNumero = (process.env.MEU_NUMERO || "").replace(/\D/g, "");
const destino = () => AVISAR_FIXO || meuNumero;

async function zapi(rota, corpo) {
  if (!usaZapi()) { console.log("[sem Z-API]", rota, corpo.phone, String(corpo.message || "").slice(0, 200)); return {}; }
  const headers = { "Content-Type": "application/json" };
  if (ZAPI.client) headers["Client-Token"] = ZAPI.client;
  try {
    const r = await fetch(`https://api.z-api.io/instances/${encodeURIComponent(ZAPI.id)}/token/${encodeURIComponent(ZAPI.token)}/${rota}`,
      { method: "POST", headers, body: JSON.stringify(corpo), signal: AbortSignal.timeout(20000) });
    const t = await r.text();
    if (!r.ok) { console.error("Z-API recusou", rota, r.status, t.slice(0, 300)); return null; }
    try { const j = JSON.parse(t); for (const k of ["messageId", "zaapId", "id"]) if (j[k]) enviadosPeloBot.add(String(j[k])); return j; } catch { return {}; }
  } catch (e) { console.error("Z-API erro", rota, e.message || e); return null; }
}
const zapiTexto = (phone, message) => zapi("send-text", { phone, message, delayTyping: Math.min(4, 1 + Math.floor(message.length / 120)) });
const avisar = msg => destino() ? zapiTexto(destino(), msg) : console.error("Sem número pra avisar (AVISAR_WHATSAPP)");

// ---------- memória (Render Key Value), com reserva em memória ----------
const REDIS_URL = process.env.REDIS_URL || "";
const P = "neg:" + (process.env.ESTADO_VERSAO || "1") + ":";
const mem = new Map();
let rsock = null, rbuf = Buffer.alloc(0), rfila = [];
const respEncode = a => `*${a.length}\r\n` + a.map(x => { x = String(x); return `$${Buffer.byteLength(x)}\r\n${x}\r\n`; }).join("");
function respParse(buf, i = 0) {
  const nl = buf.indexOf("\r\n", i); if (nl < 0) return null;
  const tipo = String.fromCharCode(buf[i]), linha = buf.toString("utf8", i + 1, nl);
  if (tipo === "+") return { v: linha, n: nl + 2 };
  if (tipo === "-") return { v: new Error(linha), n: nl + 2 };
  if (tipo === ":") return { v: Number(linha), n: nl + 2 };
  if (tipo === "$") { const len = Number(linha); if (len < 0) return { v: null, n: nl + 2 }; if (buf.length < nl + 2 + len + 2) return null; return { v: buf.toString("utf8", nl + 2, nl + 2 + len), n: nl + 2 + len + 2 }; }
  if (tipo === "*") { const len = Number(linha); let p = nl + 2; const arr = []; for (let k = 0; k < len; k++) { const r = respParse(buf, p); if (!r) return null; arr.push(r.v); p = r.n; } return { v: arr, n: p }; }
  return { v: null, n: nl + 2 };
}
function redisConn() {
  if (rsock) return rsock;
  const u = new URL(REDIS_URL), opt = { host: u.hostname, port: Number(u.port || 6379) };
  const s = u.protocol === "rediss:" ? tls.connect({ ...opt, servername: u.hostname }) : net.connect(opt);
  rsock = s; s.setKeepAlive(true);
  s.on("data", d => { rbuf = Buffer.concat([rbuf, d]); let r; while (rbuf.length && (r = respParse(rbuf))) { rbuf = rbuf.subarray(r.n); const p = rfila.shift(); if (p) (r.v instanceof Error ? p.rej(r.v) : p.res(r.v)); } });
  const fim = e => { if (rsock !== s) return; if (e) console.error("Key Value:", e.message || e); rfila.splice(0).forEach(p => p.rej(e || new Error("conexão fechada"))); rsock = null; rbuf = Buffer.alloc(0); };
  s.on("error", fim); s.on("close", () => fim());
  if (u.password) { s.write(respEncode(u.username ? ["AUTH", decodeURIComponent(u.username), decodeURIComponent(u.password)] : ["AUTH", decodeURIComponent(u.password)])); rfila.push({ res() {}, rej() {} }); }
  return s;
}
const redis = (...a) => new Promise((res, rej) => { const s = redisConn(); const t = setTimeout(() => rej(new Error("timeout")), 5000); rfila.push({ res: v => { clearTimeout(t); res(v); }, rej: e => { clearTimeout(t); rej(e); } }); s.write(respEncode(a)); });
const DIAS60 = 60 * 24 * 3600;
async function ler(k) {
  if (REDIS_URL) { try { const v = await redis("GET", k); return v ? JSON.parse(v) : null; } catch (e) { console.error("Key Value GET", e.message); } }
  return mem.has(k) ? JSON.parse(JSON.stringify(mem.get(k))) : null;
}
async function gravar(k, v) { mem.set(k, v); if (REDIS_URL) { try { await redis("SET", k, JSON.stringify(v), "EX", DIAS60); } catch (e) { console.error("Key Value SET", e.message); } } }
async function proximoId() {
  if (REDIS_URL) { try { return await redis("INCR", P + "seq"); } catch (e) { console.error("Key Value INCR", e.message); } }
  const n = (mem.get(P + "seq") || 0) + 1; mem.set(P + "seq", n); return n;
}

// ---------- IA ----------
async function openai(body, modelos = MODELS) {
  let erro;
  for (const model of modelos) {
    const b = { ...body, model };
    // gpt-6 com tools no chat/completions só aceita reasoning_effort "none"
    if (/^gpt-6/.test(model)) b.reasoning_effort = body.tools ? "none" : "low"; else if (/^gpt-5\.\d/.test(model)) b.reasoning_effort = "none"; else if (/^(gpt-5|o\d)/.test(model)) b.reasoning_effort = "low";
    const r = await fetch("https://api.openai.com/v1/chat/completions", { method: "POST", headers: { "Content-Type": "application/json", Authorization: `Bearer ${KEY}` }, body: JSON.stringify(b), signal: AbortSignal.timeout(60000) });
    const j = await r.json().catch(() => ({}));
    if (r.ok) return j;
    erro = new Error(`${model}: ${r.status} ${j.error && j.error.message}`); console.error(erro.message);
    if (r.status === 401 || r.status === 429) break;
  }
  throw erro;
}
async function transcrever(url) {
  try {
    const a = await fetch(url, { signal: AbortSignal.timeout(20000) }); if (!a.ok) return "";
    const blob = new Blob([await a.arrayBuffer()], { type: a.headers.get("content-type") || "audio/ogg" });
    for (const model of ["gpt-4o-mini-transcribe", "whisper-1"]) {
      const fd = new FormData(); fd.append("file", blob, "audio.ogg"); fd.append("model", model); fd.append("language", "pt");
      const r = await fetch("https://api.openai.com/v1/audio/transcriptions", { method: "POST", headers: { Authorization: `Bearer ${KEY}` }, body: fd });
      const j = await r.json().catch(() => ({})); if (r.ok && j.text) return j.text.trim();
      console.error("transcrição", model, r.status, j.error && j.error.message);
    }
  } catch (e) { console.error("transcrição erro", e.message || e); }
  return "";
}

// 1) filtro: é negócio ou é fã/amigo?
async function classificar(textos) {
  const j = await openai({ response_format: { type: "json_object" }, messages: [
    { role: "system", content: `Você filtra mensagens que chegam no WhatsApp PESSOAL de ${NOME}, influenciador de sinuca famoso. Ele recebe muita mensagem de fã, amigo e família.
Classifique a conversa e responda só JSON: {"tipo": "evento" | "patrocinio" | "negocio" | "retorno" | "outro"}
- "evento": convite/contratação pra ele ir a algum lugar — evento, torneio, exibição, desafio, inauguração, bar/salão de sinuca, festa, presença VIP, live presencial.
- "patrocinio": empresa/marca/loja querendo patrocinar, fazer publi, divulgação paga, parceria comercial, permuta.
- "negocio": proposta comercial sem dizer qual, OU só um cumprimento/contato sem assunto ainda ("oi", "boa tarde", "tudo bem?", "posso falar com você?", "quanto você cobra?", "tenho uma proposta").
- "retorno": a pessoa fala como se já tivesse conversado antes com ele sobre trabalho — cobra resposta, fala de algo combinado ("e aí, como ficou?", "conforme falamos", "aquele evento", "fechado então?", "te mandei a proposta", "confirmado pra sábado?").
- "outro": quando é CLARAMENTE fã, elogio, pedido de dica de sinuca, amigo, família, conversa pessoal, golpe, corrente, cobrança, pedido de dinheiro, assinatura do bot de dicas.` },
    { role: "user", content: textos.join("\n").slice(-2500) }] }, MODELS_FILTRO);
  try { return JSON.parse(j.choices[0].message.content || "{}").tipo || "outro"; } catch { return "outro"; }
}

// 2) atendimento
const hoje = () => new Date().toLocaleDateString("pt-BR", { timeZone: "America/Sao_Paulo", weekday: "long", day: "2-digit", month: "long", year: "numeric" });
function instrucoes(c) {
  const precos = temPreco ? `Valores de patrocínio que você PODE passar: ${[1, 3, 6].filter(m => PRECOS[m]).map(m => `${m} ${m === 1 ? "mês" : "meses"}: ${PRECOS[m]}`).join(" · ")}. Passe só se a pessoa perguntar ou depois de saber o plano.` : `Você NÃO tem tabela de preço: se perguntarem valor, diga que ${NOME} monta a proposta e retorna.`;
  return `Você é a *${ASSISTENTE}*, assessora do ${NOME}, influenciador de sinuca. Você atende o WhatsApp pessoal dele. Seu foco são convites pra EVENTOS e PATROCÍNIO, mas qualquer pessoa pode escrever (fã, amigo, família, contato antigo). Fale no feminino, como assessora dele ("aqui é a ${ASSISTENTE}, assessora do ${NOME}"); nunca finja ser ele. Se perguntarem se você é robô ou pessoa, diga com naturalidade que é a assistente virtual do ${NOME}.

Jeito de falar: português do Brasil, simples, educado e direto, mensagens curtas (1 a 3 frases), no máximo UMA pergunta por mensagem, no máximo 1 emoji. PRIMEIRA RESPOSTA: você é nova e não sabe quem é a pessoa (pode ser fã, amigo, família, contato antigo, empresa). Cumprimente, apresente-se como a *nova assessora* do ${NOME} ("Oi! Aqui é a ${ASSISTENTE}, a nova assessora do ${NOME}") e pergunte com educação *sobre o que seria* — a não ser que a pessoa já tenha dito.

DEPOIS QUE A PESSOA DISSER O ASSUNTO:
- Se for EVENTO ou PATROCÍNIO: siga o roteiro abaixo.
- Se for QUALQUER OUTRA COISA (fã, amigo, família, conversa que já existia antes, recado, dúvida, pedido): chame *registrar* com tipo "recado" (nome, se ela disse, + assunto) e responda só que já avisou o ${NOME} e que ele responde por aqui. Não faça mais perguntas.
- Se a primeira mensagem já deixar claro que não é evento/patrocínio (ex.: elogio de fã, "e aí Felipe, beleza?"), apresente-se e já chame *registrar* "recado" na mesma resposta.

EVENTO (convite pra ele ir/jogar/fazer presença) — pergunte nesta ordem, pulando o que já tem:
1. *onde vai ser*: nome do local + cidade/endereço
2. *nome* de quem está convidando (e a empresa/evento, se tiver)
3. *data prevista*
4. *quantos dias* de evento (ou quantas horas, se for um dia só)
Bom saber, se vier natural: o que esperam dele (jogar, exibição, presença, desafio), público esperado, se já tem verba/cachê pensado.

PATROCÍNIO (marca/empresa querendo patrocinar ou fazer publi) — pergunte nesta ordem, pulando o que já tem:
1. *empresa do quê*: o segmento/ramo (loja de material, bar, bet, roupa, suplemento etc.)
2. *cidade*
3. *nome* da pessoa
4. *plano*: quer fechar 1 mês, 3 meses ou 6 meses?
Bom saber: nome da marca/empresa e @ do Instagram.
${precos}

REGRAS
- Leia tudo que a pessoa já mandou e NÃO pergunte de novo o que ela já disse. Pule o que já tem.
- NUNCA confirme presença, data, valor, cachê, disponibilidade ou fechamento. Quem decide tudo é o ${NOME}: "vou passar pra ele e ele te retorna".
- Não negocie, não dê desconto, não prometa prazo de resposta.
- Quando tiver os 4 itens obrigatórios do tipo (ou, no recado, o assunto), chame *registrar* UMA vez e diga que já passou tudo pro ${NOME} avaliar e que a resposta vem por aqui.
- Se a pessoa não souber algum item, anote "a definir" e siga — não trave a conversa.
- Se pedirem pra falar com ele direto, diga que ele vê tudo por aqui e retorna; não passe outro contato.
Hoje é ${hoje()}.`;
}
const tools = [
  { type: "function", function: { name: "registrar", description: "Manda o resumo pro influenciador. Chame uma única vez, quando tiver os 4 itens obrigatórios.", parameters: { type: "object", properties: {
    tipo: { type: "string", enum: ["evento", "patrocinio", "recado"], description: "recado = qualquer assunto que não é evento nem patrocínio (fã, amigo, família, contato antigo)" },
    assunto: { type: "string", description: "recado: sobre o que a pessoa quer falar" },
    nome: { type: "string", description: "nome de quem está falando" }, empresa: { type: "string", description: "empresa, marca ou nome do evento" },
    lugar: { type: "string", description: "evento: local + cidade" }, data_prevista: { type: "string" }, quantos_dias: { type: "string" },
    plano: { type: "string", enum: ["1 mês", "3 meses", "6 meses", "a definir"], description: "patrocínio" },
    cidade: { type: "string" }, segmento: { type: "string" }, instagram: { type: "string" },
    resumo: { type: "string", description: "1 frase com o que a pessoa quer" }, observacoes: { type: "string", description: "o que esperam dele, público, verba, outras infos úteis" } },
    required: ["tipo", "nome", "resumo"] } } },
];
async function atender(c) {
  const j = await openai({ messages: [{ role: "system", content: instrucoes(c) }, ...(c.perfil ? [{ role: "system", content: "Nome do perfil no WhatsApp: " + c.perfil }] : []), ...c.hist.slice(-30)], tools, tool_choice: "auto" });
  const m = j.choices[0].message; let lead = null, parar = false;
  for (const t of m.tool_calls || []) {
    if (t.function.name === "registrar") { try { lead = JSON.parse(t.function.arguments || "{}"); } catch {} }
    if (t.function.name === "nao_e_negocio") parar = true;
  }
  let reply = (m.content || "").trim();
  if (!reply && (lead || parar)) {
    const j2 = await openai({ messages: [{ role: "system", content: instrucoes(c) }, ...c.hist.slice(-30), m, ...(m.tool_calls || []).map(t => ({ role: "tool", tool_call_id: t.id, content: t.function.name === "registrar" ? "Resumo enviado pro " + NOME + "." : "Ok, pare de atender." }))] });
    reply = (j2.choices[0].message.content || "").trim();
  }
  if (!reply) reply = lead ? `Prontinho! Já passei tudo pro ${NOME}, ele te retorna por aqui 🎱` : "Valeu! 🙏";
  return { reply, lead, parar };
}

// ---------- resumo mastigado ----------
function card(l, phone, id) {
  if (l.tipo === "recado") return [`📨 *RECADO PRA VOCÊ · #${id}*`, "", `*Quem:* ${l.nome || "-"}${l.empresa ? " · " + l.empresa : ""}`, `*Assunto:* ${l.assunto || l.resumo || "-"}`,
    l.observacoes && `*Obs.:* ${l.observacoes}`, "", `https://wa.me/${phone}`, "", `_Responde direto pelo seu WhatsApp quando quiser: a ${ASSISTENTE} não fala mais com essa pessoa._`].filter(x => typeof x === "string").join("\n");
  const linhas = l.tipo === "evento"
    ? [`🎱 *CONVITE PRA EVENTO · #${id}*`, "", `*Quem:* ${l.nome || "-"}${l.empresa ? " · " + l.empresa : ""}`, `*Lugar:* ${l.lugar || "a definir"}`, `*Data prevista:* ${l.data_prevista || "a definir"}`, `*Quantos dias:* ${l.quantos_dias || "a definir"}`]
    : [`💰 *PATROCÍNIO · #${id}*`, "", `*Plano:* ${l.plano || "a definir"}`, `*Nome:* ${l.nome || "-"}`, `*Cidade:* ${l.cidade || "a definir"}`, `*Segmento:* ${l.segmento || "a definir"}`, l.empresa && `*Empresa/marca:* ${l.empresa}`, l.instagram && `*Instagram:* ${l.instagram}`];
  return [...linhas.filter(Boolean), "", l.resumo && `📝 ${l.resumo}`, l.observacoes && `*Obs.:* ${l.observacoes}`, "", `https://wa.me/${phone}`, "",
    `*Responde aqui:*`, `✅ *sim ${id}* → aprova (eu aviso a pessoa e você segue com ela)`, `❌ *não ${id}* → recusa (eu respondo com educação)`,
    `_Se preferir, responde a pessoa direto pelo seu WhatsApp: a ${ASSISTENTE} para de falar com ela._`].filter(x => x !== undefined && x !== null && x !== false).join("\n");
}
async function resumoLeads() {
  const ids = (await ler(P + "leads")) || [];
  const abertos = [];
  for (const id of ids.slice(-30).reverse()) { const l = await ler(P + "lead:" + id); if (l && !l.respondido) abertos.push(l); }
  if (!abertos.length) return avisar("✅ Nenhum contato de negócio esperando resposta.");
  const lin = abertos.slice(0, 15).map(l => `${l.tipo === "evento" ? "🎱" : l.tipo === "recado" ? "📨" : "💰"} *#${l.id}* ${l.nome || "-"}${l.tipo === "evento" ? ` · ${l.lugar || "?"} · ${l.data_prevista || "?"}` : l.tipo === "recado" ? ` · ${l.assunto || "?"}` : ` · ${l.plano || "?"} · ${l.segmento || "?"}`}\nhttps://wa.me/${l.phone}`);
  return avisar(`📋 *Esperando sua resposta (${abertos.length})*\n\n${lin.join("\n\n")}`);
}

async function comando(texto) {
  if (/^\s*seguir\b/i.test(texto)) return seguir(texto);
  const m = texto.trim().match(/^(sim|s|ok|aprovad[oa]|aprovar|aprovo|topo|n[aã]o|nao|n|recusar|recuso|recusad[oa])\b\s*#?\s*(\d+)/i);
  if (/^\s*(resumo|lista|pendentes)/i.test(texto)) return resumoLeads();
  if (!m) return avisar("Comandos:\n✅ *sim 12* → aprova o contato #12\n❌ *não 12* → recusa o contato #12\n📋 *resumo* → quem está esperando resposta");
  const sim = /^(sim|s|ok|aprov|topo)/i.test(m[1]), id = Number(m[2]);
  const l = await ler(P + "lead:" + id);
  if (!l) return avisar(`Não achei o contato #${id}.`);
  return naFila(l.phone, async () => {
    const c = await conversa(l.phone);
    if (l.tipo === "recado") return avisar(`O #${id} é um recado, não tem aprovação: responde direto pelo seu WhatsApp. https://wa.me/${l.phone}`);
    const oQue = l.tipo === "evento" ? "o convite" : "a proposta de patrocínio";
    const msg = sim
      ? `Boa notícia! O ${NOME} topou ${oQue} 🎱 Ele vai falar com você por aqui pra acertar os detalhes.`
      : `Obrigado pelo contato e pel${l.tipo === "evento" ? "o convite" : "a proposta"}! Dessa vez o ${NOME} não vai conseguir, mas o contato fica guardado 🙏`;
    await enviar(l.phone, c, msg);
    c.hist.push({ role: "assistant", content: msg }); c.status = "dele"; await salvar(l.phone, c);
    l.respondido = true; l.decisao = sim ? "aprovado" : "recusado"; await gravar(P + "lead:" + id, l);
    console.log("Decisão", id, l.decisao);
    return avisar(sim ? `✅ Avisei ${l.nome || "a pessoa"} (#${id}) que você topou. Agora é com você: https://wa.me/${l.phone}` : `❌ Respondi ${l.nome || "a pessoa"} (#${id}) recusando com educação.`);
  });
}

// ---------- conversas ----------
// status: "nada" (não é negócio / ainda não sabe) · "lead" (atendendo) · "enviado" (resumo já foi) · "dele" (o influenciador assumiu)
const nova = () => ({ status: "nada", hist: [], recentes: [], perfil: "", botIds: [] });
const conversa = async phone => (await ler(P + "c:" + phone)) || nova();
const salvar = (phone, c) => gravar(P + "c:" + phone, c);
const buffers = new Map(), filas = new Map(), vistos = new Set();
setInterval(() => { if (vistos.size > 5000) vistos.clear(); if (enviadosPeloBot.size > 5000) enviadosPeloBot.clear(); }, 3600 * 1000);
const naFila = (phone, fn) => { const p = (filas.get(phone) || Promise.resolve()).then(fn).catch(e => console.error("fila", e)); filas.set(phone, p); return p; };

async function enviar(phone, c, msg) {
  const r = await zapiTexto(phone, msg); const id = r && (r.messageId || r.id || r.zaapId);
  if (id) c.botIds = [...(c.botIds || []), String(id)].slice(-60);
}
async function processar(phone) {
  const b = buffers.get(phone); buffers.delete(phone);
  if (!b || !b.partes.length) return;
  const c = await conversa(phone);
  const texto = b.partes.join("\n");
  if (!c.perfil && b.nome) c.perfil = b.nome;
  if (c.status === "dele") return;
  if (c.status === "duvida") {
    await avisar(`⏸️ *${c.perfil || "+" + phone}* mandou:\n"${texto.slice(0, 500)}"\n\nConversa pausada porque você respondeu alguém que eu não identifiquei. Se essa pessoa não é com você, manda *seguir ${phone.replace(/^55/, "")}*.\nhttps://wa.me/${phone}`);
    return salvar(phone, c);
  }
  if (c.status === "enviado") {
    await avisar(`💬 *${c.perfil || "+" + phone}* (contato #${c.leadId}) mandou:\n"${texto.slice(0, 500)}"\n\nhttps://wa.me/${phone}`);
    return salvar(phone, c);
  }
  if (c.status === "nada") {
    c.recentes = [...(c.recentes || []), texto].slice(-6);
    console.log("Conversa nova", phone);
    c.status = "lead";
    c.hist = c.recentes.map(t => ({ role: "user", content: t.slice(0, 2500) })); c.recentes = [];
  } else c.hist.push({ role: "user", content: texto.slice(0, 2500) });
  try {
    const r = await atender(c);
    c.hist.push({ role: "assistant", content: r.reply }); c.hist = c.hist.slice(-30);
    await enviar(phone, c, r.reply);
    if (r.parar) { c.status = "nada"; c.hist = []; console.log("Não era negócio", phone); }
    if (r.lead) {
      const id = await proximoId();
      const l = { ...r.lead, id, phone, quando: Date.now() };
      await gravar(P + "lead:" + id, l);
      await gravar(P + "leads", [...((await ler(P + "leads")) || []), id].slice(-200));
      c.status = l.tipo === "recado" ? "dele" : "enviado"; c.leadId = id;
      console.log("Contato registrado #" + id, l.tipo, phone);
      await avisar(card(l, phone, id));
    }
    await salvar(phone, c);
  } catch (e) { console.error("Erro no atendimento", e.message || e); c.hist.pop(); await salvar(phone, c); }
}

// ---------- quando o WhatsApp esconde o número (@lid) ----------
// Guarda nome/foto de quem escreveu nos últimos dias. Se o dono responder um código @lid desconhecido,
// tenta achar a pessoa pelo nome/foto; se não der pra ter certeza, PAUSA as conversas recentes (na dúvida, fica quieta).
const normNome = s => String(s || "").normalize("NFD").replace(/[̀-ͯ]/g, "").toLowerCase().replace(/[^a-z0-9]+/g, " ").trim();
async function lembrarContato(phone, ev) {
  const r = (await ler(P + "recentes")) || {};
  r[phone] = { nome: normNome(ev.chatName || ev.senderName), foto: String(ev.photo || ev.senderPhoto || ""), quando: Date.now() };
  const lim = Date.now() - 3 * 24 * 3600 * 1000;
  await gravar(P + "recentes", Object.fromEntries(Object.entries(r).filter(([, v]) => v.quando > lim).sort((a, b) => b[1].quando - a[1].quando).slice(0, 200)));
}
async function acharPeloLid(lid, ev) {
  const r = (await ler(P + "recentes")) || {};
  const nome = normNome(ev.chatName), foto = String(ev.photo || "");
  const porNome = nome ? Object.keys(r).filter(p => r[p].nome && r[p].nome === nome) : [];
  const porFoto = foto ? Object.keys(r).filter(p => r[p].foto && r[p].foto === foto) : [];
  const unico = porNome.length === 1 ? porNome[0] : porFoto.length === 1 ? porFoto[0] : null;
  if (unico) { await gravar(P + "lid:" + lid, unico); console.log("Código @lid reconhecido pelo nome/foto", lid, unico); return { phone: unico }; }
  return { candidatos: porNome.length ? porNome : Object.keys(r).filter(p => Date.now() - r[p].quando < 3 * 3600 * 1000) };
}
async function pausarNaDuvida(lid, ev, candidatos) {
  const pausados = [];
  for (const p of candidatos) {
    const c = await conversa(p);
    if (!LID_ATIVOS.includes(c.status)) continue;
    c.statusAntes = c.status; c.status = "duvida"; await salvar(p, c);
    pausados.push(p);
  }
  console.log("Dono respondeu um @lid desconhecido", lid, "· pausadas:", pausados.join(",") || "nenhuma");
  if (!pausados.length) return;
  const lista = [];
  for (const p of pausados) { const c = await conversa(p); lista.push(`• ${c.perfil || (c.pedido && c.pedido.nome) || "sem nome"} (+${p})`); }
  await LID_AVISAR(`⚠️ *${LID_QUEM}* · Você respondeu alguém que o WhatsApp não me mostrou o número${ev.chatName ? ` (aparece como *${String(ev.chatName).slice(0, 40)}*)` : ""}.\n\nPra não falar por cima de você, pausei:\n${lista.join("\n")}\n\nSe alguma dessas NÃO é com você, manda *seguir* + o número, ex.: *seguir ${pausados[0].replace(/^55/, "")}*`);
}
async function seguir(texto) {
  let n = texto.replace(/\D/g, ""); if (n.length === 10 || n.length === 11) n = "55" + n;
  if (!n) return LID_AVISAR("Manda *seguir* + o número, ex.: *seguir 11999999999*");
  const c = await conversa(n);
  if (c.status !== "duvida") return LID_AVISAR(`Não tem conversa pausada com +${n}.`);
  c.status = c.statusAntes || LID_PADRAO; delete c.statusAntes; await salvar(n, c);
  console.log("Voltou a atender", n);
  return LID_AVISAR(`✅ Voltei a atender +${n}.`);
}

const LID_ATIVOS = ["nada", "lead"], LID_PADRAO = "lead", LID_QUEM = ASSISTENTE + " · " + NOME;
const LID_AVISAR = msg => avisar(msg);
const lidsDoEvento = ev => { const a = new Set(); for (const v of Object.values(ev || {})) if (typeof v === "string" && /^\d{6,}@lid$/.test(v)) a.add(v.replace(/\D/g, "")); return [...a]; };
async function receber(ev) {
  if (ev.connectedPhone && !meuNumero) meuNumero = String(ev.connectedPhone).replace(/\D/g, "");
  let phone = String(ev.phone || "").replace(/\D/g, "");
  const ehLid = String(ev.phone || "").includes("@lid");
  if (!ev.fromMe && !ehLid && phone && !ev.isGroup && !ev.isNewsletter && phone !== AVISAR_FIXO && phone !== meuNumero) { for (const l of lidsDoEvento(ev)) gravar(P + "lid:" + l, phone); lembrarContato(phone, ev).catch(() => {}); }
  if (ev.fromMe && ehLid && ev.type === "ReceivedCallback" && !ev.isGroup) {
    const real = await ler(P + "lid:" + phone);
    if (real) phone = String(real);
    else {
      if (ev.fromApi || enviadosPeloBot.has(String(ev.messageId))) return;
      const quando0 = Number(ev.momment || 0); if (quando0 && Date.now() - quando0 > 5 * 60 * 1000) return;
      const a = await acharPeloLid(phone, ev);
      if (a.phone) phone = a.phone;
      else { await new Promise(r => setTimeout(r, 4000)); if (enviadosPeloBot.has(String(ev.messageId))) return; return pausarNaDuvida(phone, ev, a.candidatos); }
    }
  }
  if (ev.type && ev.type !== "ReceivedCallback") return;
  if (!phone || ev.isGroup || ev.isNewsletter || ev.broadcast || ev.isStatusReply || (String(ev.phone).includes("@") && !(ev.fromMe && ehLid))) return;
  if (ev.messageId) { if (vistos.has(ev.messageId)) return; vistos.add(ev.messageId); }
  const quando = Number(ev.momment || ev.moment || 0);
  if (quando && (quando < ATIVO_DESDE || Date.now() - quando > 5 * 60 * 1000)) return;

  // o próprio influenciador mandou mensagem nessa conversa → ela para aqui pra sempre
  if (ev.fromMe) {
    await new Promise(r => setTimeout(r, 4000));
    if (enviadosPeloBot.has(String(ev.messageId)) || ev.fromApi || phone === meuNumero || phone === AVISAR_FIXO) return;
    const c = await conversa(phone);
    if ((c.botIds || []).includes(String(ev.messageId))) return;
    const pend = buffers.get(phone); if (pend) { clearTimeout(pend.timer); buffers.delete(phone); }
    if (c.status !== "dele") {
      if (c.leadId) { const l = await ler(P + "lead:" + c.leadId); if (l) { l.respondido = true; await gravar(P + "lead:" + c.leadId, l); } }
      c.status = "dele"; await salvar(phone, c); console.log("Ele assumiu a conversa", phone);
    }
    return;
  }
  let texto = ev.text?.message || ev.buttonsResponseMessage?.message || ev.listResponseMessage?.title || "";
  // comandos de quem recebe os resumos
  if (phone === AVISAR_FIXO) { if (texto) await comando(texto); return; }
  if (phone === meuNumero || NUNCA.has(phone)) return;

  if (ev.image) texto = "[mandou uma foto]" + (ev.image.caption ? " " + ev.image.caption : "");
  else if (ev.video) texto = "[mandou um vídeo]" + (ev.video.caption ? " " + ev.video.caption : "");
  else if (ev.document) texto = "[mandou um arquivo]" + (ev.document.fileName ? " " + ev.document.fileName : "") + (ev.document.caption ? " " + ev.document.caption : "");
  else if (ev.audio) {
    const c0 = await conversa(phone); if (c0.status === "dele") return;
    const t = ev.audio.audioUrl && KEY ? await transcrever(ev.audio.audioUrl) : "";
    texto = t ? `[áudio] ${t}` : "[mandou um áudio que não deu pra ouvir]";
  } else if (ev.location) texto = `[mandou a localização] ${ev.location.address || ""}`.trim();
  if (!texto) return;

  let b = buffers.get(phone);
  if (!b) { b = { partes: [], timer: null, nome: "" }; buffers.set(phone, b); }
  if (!b.nome) b.nome = String(ev.senderName || ev.chatName || "").slice(0, 60);
  b.partes.push(texto); clearTimeout(b.timer);
  b.timer = setTimeout(() => naFila(phone, () => processar(phone)), ESPERA_MS);
}

http.createServer((req, res) => {
  if (req.method === "POST" && ZAPI.secret && req.url.split("?")[0] === "/zapi/" + ZAPI.secret) {
    let body = "";
    req.on("data", d => { body += d; if (body.length > 2000000) req.destroy(); });
    req.on("end", () => { res.end("ok"); let ev; try { ev = JSON.parse(body || "{}"); } catch { return; } if (!KEY) return console.error("Mensagem recebida mas falta OPENAI_API_KEY"); receber(ev).catch(e => console.error(e)); });
    return;
  }
  res.setHeader("Content-Type", "text/plain; charset=utf-8");
  if (req.url === "/health") return res.end(`ok · IA: ${KEY ? "ligada" : "desligada"} · WhatsApp: ${usaZapi() ? "Z-API ok" : "desligado"} · avisos pra: ${destino() ? "ok" : "falta"}`);
  res.end(`Equipe do ${NOME} · negócios pelo WhatsApp`);
}).listen(PORT, () => console.log(`Negócios do ${NOME} no ar na porta ${PORT} · IA: ${KEY ? "ligada" : "DESLIGADA (falta OPENAI_API_KEY)"} · WhatsApp: ${usaZapi() ? "Z-API ok" : "desligado"} · avisos pra: ${AVISAR_FIXO ? "número configurado" : "o próprio número"} · memória: ${REDIS_URL ? "Key Value" : "temporária"}`));

if (KEY) setTimeout(async () => {
  const t0 = Date.now();
  try { await openai({ messages: [{ role: "user", content: "Responda só: ok" }] }); console.log(`Teste da IA: ok em ${((Date.now() - t0) / 1000).toFixed(1)}s`); }
  catch (e) { console.error("Teste da IA FALHOU", e.message || e); }
}, 2000);
