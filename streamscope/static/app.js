const $ = id => document.getElementById(id);
const pct = n => (n*100).toFixed(2)+'%';
const colors=['#85efc4','#86adff','#ecbc77','#c59bfa','#f08090','#70d4df'];
const esc = s => String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
async function update(){
 try{
 const r=await fetch('/api/state'); if(!r.ok)throw Error('API failed'); const s=await r.json();
 $('status').textContent=s.stale?'STALE TELEMETRY':'● LIVE TELEMETRY'; $('status').style.color=s.stale?'#ffa16b':'#85efc4';
 $('mode').textContent=s.mode;const external=s.mode.startsWith('Kafka');$('incident').disabled=external;$('recover').disabled=external;if(external)$('control-note').textContent='Kafka producer drives incidents: 60 s healthy, 90 s degraded on cdn-b / us-east, 90 s recovery.';
 const n=s.groups.reduce((a,g)=>a+g.samples,0);const weighted=k=>s.groups.reduce((a,g)=>a+g[k]*g.samples,0)/(n||1);
 $('events').textContent=n.toLocaleString();$('ratio').textContent=pct(s.groups.reduce((a,g)=>a+g.rebuffer_ms,0)/(s.groups.reduce((a,g)=>a+g.play_ms,0)||1));$('startup').textContent=(weighted('startup_ms')/1000).toFixed(2)+' s';
 const active=s.alerts.filter(a=>a.status==='firing');$('alerts').textContent=active.length;$('alerts').className=active.length?'bad':'good';
 $('regions').innerHTML=s.groups.map(g=>{const sig=s.signals.find(x=>x.region===g.region&&x.cdn===g.cdn);return `<tr><td>${esc(g.region)} <span style="color:#8c9cb2">/ ${esc(g.cdn)}</span></td><td class="${g.rebuffer_ratio>.03?'bad':'good'}">${pct(g.rebuffer_ratio)}</td><td>${(g.bitrate_kbps/1000).toFixed(1)} Mbps</td><td>${pct(g.error_rate)}</td><td class="${sig?.anomaly?'bad':'good'}">${sig?.anomaly?'Anomaly':sig?.ready?'Stable':'Learning'}</td></tr>`}).join('');
 $('timeline').innerHTML=s.alerts.length?s.alerts.slice(0,5).map(a=>`<div class="event"><b class="${a.status==='firing'?'bad':'good'}">${a.status==='firing'?'● FIRING':'✓ RESOLVED'} · ${esc(a.region)} / ${esc(a.cdn)}</b><p>${esc(a.message)}</p><small>${new Date(a.opened*1000).toLocaleTimeString()} · current ratio ${pct(a.ratio)}</small></div>`).join(''):'<div class="empty">No incidents. Delivery is healthy.<br><small>Inject an incident to watch detection and recovery.</small></div>';
 $('pipeline').textContent=`${s.throughput_eps.toFixed(1)} events/s · event age ${s.event_age_seconds===null?'—':s.event_age_seconds.toFixed(1)+'s'} · ${s.counts.gold.toLocaleString()} gold windows · batch ${s.meta.last_batch?new Date(s.meta.last_batch*1000).toLocaleTimeString():'pending'}`;
 const keys=[...new Set(s.history.map(h=>h.region+' / '+h.cdn))];let max=Math.max(.05,...s.history.map(h=>h.ratio))*1.15;const minT=s.now-600;const x=t=>45+(t-minT)/600*940;const y=v=>185-v/max*160;
 let svg=[0,.03,max].map(v=>`<line x1="45" x2="985" y1="${y(v)}" y2="${y(v)}" stroke="${v===.03?'#7d5946':'#243448'}" stroke-dasharray="${v===.03?'5 5':'0'}"/><text x="0" y="${y(v)+4}" fill="#8c9cb2" font-size="10">${(v*100).toFixed(1)}%</text>`).join('');
 keys.forEach((key,i)=>{const pts=s.history.filter(h=>h.region+' / '+h.cdn===key).map(h=>`${x(h.window_start)},${y(h.ratio)}`).join(' ');svg+=`<polyline fill="none" stroke="${colors[i%6]}" stroke-width="2" points="${pts}"/>`});
 svg+='<text x="45" y="212" fill="#8c9cb2" font-size="10">10 minutes ago</text><text x="960" y="212" fill="#8c9cb2" font-size="10">Now</text>';$('chart').innerHTML=svg;
 $('legend').innerHTML=keys.map((k,i)=>`<span><span style="color:${colors[i%6]}">●</span> ${esc(k)}</span>`).join('');
 }catch(e){$('status').textContent='CONNECTION LOST';}finally{setTimeout(update,2000)}
}
for(const [id,path] of [['incident','incident'],['recover','recover']])$(id).onclick=async()=>{try{const r=await fetch('/api/'+path,{method:'POST'});if(!r.ok)throw Error('Control request failed');}catch(e){$('status').textContent=e.message;}};
update();
