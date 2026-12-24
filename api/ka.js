// 같이 하기 서버 점검: 하루 한 번 읽어서 잠들지 않게 하고, 두 연결 사이에 신호가 오가는지 확인
const H = 'uozhngctjtpayzazbdnz.supabase.co', K = 'sb_publishable_abSC5XFBd38UDFxHsUksKw_uo01-gfc';
const join = t => new Promise((ok, no) => {
  const w = new WebSocket(`wss://${H}/realtime/v1/websocket?vsn=1.0.0&apikey=${K}`); const x = setTimeout(() => no(new Error('join timeout')), 7000);
  w.onopen = () => w.send(JSON.stringify({ topic: t, event: 'phx_join', payload: { config: { broadcast: { ack: false, self: false }, presence: { enabled: false }, private: false } }, ref: '1', join_ref: '1' }));
  w.onmessage = m => { const d = JSON.parse(m.data); if (d.event === 'phx_reply' && d.ref === '1') { clearTimeout(x); d.payload.status === 'ok' ? ok(w) : no(new Error('join ' + JSON.stringify(d.payload).slice(0, 200))); } };
  w.onerror = () => { clearTimeout(x); no(new Error('socket')); };
});
module.exports = async (q, s) => {
  const o = {}; let a, b;
  try { const r = await fetch(`https://${H}/rest/v1/keepalive?select=id`, { headers: { apikey: K } }); o.db = r.ok ? (await r.json()).length : r.status; } catch (e) { o.db = 'fail'; }
  try {
    const t = 'realtime:ab-check' + Math.random().toString(36).slice(2, 8);[a, b] = await Promise.all([join(t), join(t)]); const t0 = Date.now();
    o.ms = await new Promise((ok, no) => { const x = setTimeout(() => no(new Error('no message')), 6000); b.onmessage = m => { const d = JSON.parse(m.data); if (d.event === 'broadcast' && d.payload.event === 'x' && d.payload.payload.e === 'ping') { clearTimeout(x); ok(Date.now() - t0); } }; a.send(JSON.stringify({ topic: t, event: 'broadcast', payload: { type: 'broadcast', event: 'x', payload: { e: 'ping', i: 'check' } }, ref: '2', join_ref: '1' })); });
  } catch (e) { o.err = String(e.message); }
  for (const w of [a, b]) try { w && w.close(); } catch (e) { }
  s.setHeader('Cache-Control', 'public, max-age=0, s-maxage=300'); s.status(o.ms >= 0 && o.db === 1 ? 200 : 503).json(o);
};
