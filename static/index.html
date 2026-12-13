<!doctype html>
<html lang="ar" dir="rtl">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>AI Signal Hunter</title>
<script src="https://s3.tradingview.com/tv.js"></script>
<style>
:root{--bg:#0b1020;--panel:#121a2d;--line:#283652;--text:#edf3ff;--muted:#9eacc7;--green:#25c58a;--red:#ff6375;--blue:#74a7ff;--gold:#e6bc68}
*{box-sizing:border-box}body{margin:0;background:linear-gradient(145deg,#0b1020,#101b31);color:var(--text);font-family:system-ui,-apple-system,Segoe UI,Tahoma,Arial,sans-serif}
header{padding:22px 4vw;border-bottom:1px solid var(--line);display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap}
h1{font-size:clamp(22px,3vw,32px);margin:0}h2{font-size:18px;margin:0 0 14px}.sub{color:var(--muted);font-size:13px;margin-top:5px}
.wrap{max-width:1440px;margin:auto;padding:22px 4vw 50px}.row{display:grid;grid-template-columns:repeat(12,1fr);gap:14px;margin-bottom:14px}.card{background:rgba(18,26,45,.94);border:1px solid var(--line);border-radius:16px;padding:17px;min-width:0}
.c3{grid-column:span 3}.c6{grid-column:span 6}.c12{grid-column:span 12}
.kicker{color:var(--muted);font-size:12px}.value{font-size:26px;font-weight:750;letter-spacing:-.5px;margin-top:7px}.green{color:var(--green)}.red{color:var(--red)}.gold{color:var(--gold)}
.pill{display:inline-flex;align-items:center;gap:6px;border:1px solid var(--line);border-radius:999px;padding:6px 10px;font-size:12px;color:var(--muted)}
.dot{width:7px;height:7px;border-radius:50%;background:var(--green);display:inline-block}
.chart{height:400px;border-radius:10px;overflow:hidden;background:#0c1426}.chart iframe{width:100%;height:100%;border:0}
.metric{display:flex;justify-content:space-between;padding:9px 0;border-bottom:1px solid #24304a;font-size:13px}.metric:last-child{border-bottom:0}
.notice{background:#30291a;border:1px solid #66562d;color:#f6d998;padding:12px 14px;border-radius:12px;font-size:13px;line-height:1.7}
.small{font-size:12px;color:var(--muted);line-height:1.7}
.dp{background:linear-gradient(135deg,#0f1a2e,#13203a);border:2px solid #2b4a76;text-align:center;margin-bottom:15px;}
.dp.wait{border-color:#64748b}
.dp.buy{border-color:#25c58a;box-shadow:0 0 20px rgba(37,197,138,.15)}
.dp.sell{border-color:#ff6375;box-shadow:0 0 20px rgba(255,99,117,.15)}
.dp-title{font-size:16px;color:var(--muted);letter-spacing:.5px;margin-bottom:10px}
.dp-verdict{font-size:28px;font-weight:800;letter-spacing:-1px;margin:15px 0}
.dp-grid{display:grid;grid-template-columns:1fr 1fr 1fr;gap:15px;margin-top:20px;text-align:right}
.dp-box{background:rgba(0,0,0,.25);border-radius:12px;padding:15px;border:1px solid rgba(255,255,255,.05);text-align:center}
.dp-box h4{margin:0 0 8px;font-size:14px;color:var(--muted);font-weight:500}
.dp-box .v{font-size:24px;font-weight:800}
.dp-box .sub{font-size:13px;margin-top:5px;color:var(--muted)}
.log-container { max-height: 400px; overflow-y: auto; border: 1px solid var(--line); border-radius: 8px; }
.log-table{width:100%;border-collapse:collapse;font-size:12px;}
.log-table th, .log-table td{padding:8px;border-bottom:1px solid var(--line);text-align:center;}
.log-table th{color:var(--muted);font-weight:500;background:var(--panel);position:sticky;top:0;}
.status-pending { color: var(--gold); }
.status-win { color: var(--green); }
.status-loss { color: var(--red); }
@media(max-width:900px){.c3,.c6{grid-column:span 12}.chart{height:330px}.value{font-size:23px}.dp-grid{grid-template-columns:1fr}}
</style></head>
<body>
<header><div><h1>AI Signal Hunter <span style="color:var(--blue)">₿</span></h1><div class="sub">نظام التحقق التاريخي المزدوج</div></div><div class="controls"><span class="pill"><span class="dot"></span> Bybit Futures</span><span class="pill" id="wsstate">جاري الاتصال...</span></div></header>
<main class="wrap">
<div class="notice" style="margin-bottom:15px"><b>تنبيه:</b> النظام يرفض أي صفقة إذا كانت نسبة نجاحها التاريخية (آخر 15 يوماً) أقل من 60%. الهدف 10% والوقف 5%.</div>

<div class="row">
<div class="card c3"><div class="kicker">السعر الحالي</div><div class="value" id="price">—</div><div class="sub" id="priceTime">—</div></div>
<div class="card c3"><div class="kicker">حالة النظام</div><div class="value" style="font-size:20px" id="status">—</div><div class="sub">الاتصال</div></div>
<div class="card c6"><div class="kicker">إحصائيات النجاح (مباشر)</div>
  <div class="metric"><span>النافذة 1 (AI):</span><b class="green" id="w1">—</b> / <b class="red" id="l1">—</b></div>
  <div class="metric"><span>النافذة 2 (كسر الترند):</span><b class="green" id="w2">—</b> / <b class="red" id="l2">—</b></div>
</div>
</div>

<div class="card c12 dp wait" id="dp-panel1">
  <div class="dp-title">🧠 النافذة 1: AI + تحقق تاريخي</div>
  <div class="dp-verdict" id="dp-verdict1">جاري التحليل...</div>
  <div id="dp-reason1" class="small" style="font-size:14px; color:var(--gold); margin-bottom:15px;"></div>
  <div class="dp-grid" id="dp-body1" style="display:none;">
    <div class="dp-box"><h4>سعر الدخول</h4><div class="v" id="d-entry1">—</div></div>
    <div class="dp-box"><h4>الهدف (TP)</h4><div class="v green" id="d-tp1">—</div><div class="sub" id="d-tp-info1">—</div></div>
    <div class="dp-box"><h4>وقف الخسارة</h4><div class="v red" id="d-sl1">—</div><div class="sub" id="d-sl-info1">—</div></div>
  </div>
</div>

<div class="card c12 dp wait" id="dp-panel2">
  <div class="dp-title">📈 النافذة 2: كسر خط الترند (15د) + تحقق تاريخي</div>
  <div class="dp-verdict" id="dp-verdict2">جاري التحليل...</div>
  <div id="dp-reason2" class="small" style="font-size:14px; color:var(--gold); margin-bottom:15px;"></div>
  <div class="dp-grid" id="dp-body2" style="display:none;">
    <div class="dp-box"><h4>سعر الدخول</h4><div class="v" id="d-entry2">—</div></div>
    <div class="dp-box"><h4>الهدف (TP)</h4><div class="v green" id="d-tp2">—</div><div class="sub" id="d-tp-info2">—</div></div>
    <div class="dp-box"><h4>وقف الخسارة</h4><div class="v red" id="d-sl2">—</div><div class="sub" id="d-sl-info2">—</div></div>
  </div>
</div>

<div class="row">
<div class="card c6"><h2>سجل النافذة 1 (AI)</h2><div class="log-container" id="log1"></div></div>
<div class="card c6"><h2>سجل النافذة 2 (كسر الترند)</h2><div class="log-container" id="log2"></div></div>
</div>

<div class="row">
<div class="card c12"><h2>الرسم البياني</h2><div class="chart" id="tvchart"></div></div>
</div>
</main>

<script>
const $=id=>document.getElementById(id);
let ws=null;
const fmt=n=>Number.isFinite(Number(n))?Number(n).toLocaleString('en-US',{maximumFractionDigits:2}):'—';

function setPrice(p){ $('price').textContent=fmt(p)+' USDT'; $('priceTime').textContent='آخر تحديث: '+new Date().toLocaleTimeString('ar'); }

function connectWS(){
  try {
    ws = new WebSocket('wss://stream.bybit.com/v5/public/linear');
    ws.onopen = () => { $('wsstate').textContent = 'متصل'; $('status').textContent = 'متصل'; ws.send(JSON.stringify({ op: 'subscribe', args: ['tickers.BTCUSDT'] })); };
    ws.onmessage = e => { const msg = JSON.parse(e.data); const d = msg && msg.data; if (d && d.lastPrice) setPrice(d.lastPrice); };
    ws.onclose = () => { $('wsstate').textContent = 'انقطع'; $('status').textContent = 'انقطع'; setTimeout(connectWS, 3000); };
  } catch(e) {}
}

function initTV(){if(window.TradingView){new TradingView.widget({autosize:true,symbol:'BYBIT:BTCUSDT.P',interval:'15',timezone:'Asia/Dubai',theme:'dark',style:'1',locale:'ar_AE',container_id:'tvchart'});}}

function renderBox(d, panelId, verdictId, reasonId, bodyId, entryId, tpId, tpInfoId, slId, slInfoId) {
    const panel = $(panelId);
    panel.className = 'card c12 dp ' + (d.side === 'BUY' ? 'buy' : d.side === 'SELL' ? 'sell' : 'wait');
    const verdict = $(verdictId);
    const reason = $(reasonId);
    const body = $(bodyId);
    
    if (d.side === 'WAIT') {
      verdict.textContent = 'انتظار (WAIT)';
      verdict.style.color = '#9eacc7';
      reason.textContent = d.reason;
      body.style.display = 'none';
    } else {
      verdict.textContent = d.side === 'BUY' ? 'شراء (BUY)' : 'بيع (SELL)';
      verdict.style.color = d.side === 'BUY' ? '#25c58a' : '#ff6375';
      reason.textContent = d.reason;
      body.style.display = 'grid';
      $(entryId).textContent = fmt(d.entry);
      $(tpId).textContent = fmt(d.tp);
      $(tpInfoId).innerHTML = `<b class="green">+$${d.profit_usd}</b> (ربح 10%)`;
      $(slId).textContent = fmt(d.sl);
      $(slInfoId).innerHTML = `<b class="red">-$${d.loss_usd}</b> (خسارة 5%)`;
    }
}

function renderLog(history, containerId) {
    if (!history || !history.length) {
        $(containerId).innerHTML = '<div class="small" style="padding:10px;">لا توجد تنبؤات بعد.</div>';
        return;
    }
    let html = `<table class="log-table"><thead><tr><th>الوقت</th><th>الاتجاه</th><th>الدخول</th><th>تاريخياً</th><th>النتيجة</th><th>الربح</th></tr></thead><tbody>`;
    history.forEach(h => { 
        let res = h.result === 'win' ? '<span class="status-win">نجح</span>' : h.result === 'loss' ? '<span class="status-loss">فشل</span>' : '<span class="status-pending">معلق</span>';
        let profit = h.result === 'win' ? '<span class="green">+10%</span>' : h.result === 'loss' ? '<span class="red">-5%</span>' : '—';
        let hw = h.hist_win_rate ? h.hist_win_rate + '%' : '—';
        let time = new Date(h.time * 1000).toLocaleString('ar', {hour: '2-digit', minute:'2-digit'});
        html += `<tr><td>${time}</td><td>${h.side}</td><td>${fmt(h.entry)}</td><td class="gold">${hw}</td><td>${res}</td><td>${profit}</td></tr>`;
    });
    html += `</tbody></table>`;
    $(containerId).innerHTML = html;
}

async function refreshDecisions(){
  try {
    const r1 = await fetch('/api/decision1'); const d1 = await r1.json();
    renderBox(d1, 'dp-panel1', 'dp-verdict1', 'dp-reason1', 'dp-body1', 'd-entry1', 'd-tp1', 'd-tp-info1', 'd-sl1', 'd-sl-info1');
    
    const r2 = await fetch('/api/decision2'); const d2 = await r2.json();
    renderBox(d2, 'dp-panel2', 'dp-verdict2', 'dp-reason2', 'dp-body2', 'd-entry2', 'd-tp2', 'd-tp-info2', 'd-sl2', 'd-sl-info2');

    const rLogs = await fetch('/api/logs'); const logs = await rLogs.json();
    if (logs) {
        $('w1').textContent = logs.win1 || 0; $('l1').textContent = logs.loss1 || 0; renderLog(logs.history1, 'log1');
        $('w2').textContent = logs.win2 || 0; $('l2').textContent = logs.loss2 || 0; renderLog(logs.history2, 'log2');
    }
  } catch(e) {}
}

connectWS(); initTV(); refreshDecisions();
setInterval(refreshDecisions, 10000); 
</script>
</body>
</html>
