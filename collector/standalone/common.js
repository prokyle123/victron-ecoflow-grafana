
window.SolarUI=(()=>{
 const $=id=>document.getElementById(id);
 const q=s=>document.querySelector(s);
 const qa=s=>[...document.querySelectorAll(s)];
 const finite=v=>v!==null&&v!==undefined&&Number.isFinite(Number(v));
 const n=(v,d=1)=>finite(v)?Number(v).toFixed(d):"--";
 const power=v=>finite(v)?`${n(v,Math.abs(Number(v))<10?1:0)} W`:"--";
 const energy=v=>!finite(v)?"--":Math.abs(Number(v))>=1000?`${n(Number(v)/1000,2)} kWh`:`${n(v,1)} Wh`;
 const amps=v=>finite(v)?`${n(v,3)} A`:"--";
 const volts=v=>finite(v)?`${n(v,2)} V`:"--";
 const percent=v=>finite(v)?`${n(v,0)}%`:"--";
 const duration=m=>{if(!finite(m))return"--";m=Math.max(0,Number(m));const d=Math.floor(m/1440),h=Math.floor((m%1440)/60),mm=Math.round(m%60);return d?`${d}d ${h}h`:h?`${h}h ${mm}m`:`${mm}m`};
 const title=s=>String(s||"unknown").replaceAll("_"," ").replace(/\b\w/g,c=>c.toUpperCase());
 async function get(url){const r=await fetch(url,{cache:"no-store"});if(!r.ok)throw new Error(`${r.status} ${url}`);return r.json()}
 function set(id,val){const e=$(id);if(e)e.textContent=val}
 function html(id,val){const e=$(id);if(e)e.innerHTML=val}
 function width(id,val){const e=$(id);if(e)e.style.width=`${Math.max(0,Math.min(100,Number(val)||0))}%`}
 function ring(id,val){const e=$(id);if(!e)return;const p=finite(val)?Math.max(0,Math.min(100,Number(val))):0;e.style.setProperty("--p",p);e.style.setProperty("--ring",p<=10?"var(--red)":p<=25?"var(--yellow)":"var(--green)")}
 function health(d){return Boolean(d&&d.collector_running&&d.shunt_online&&d.mppt_online)}
 function updateStatus(d){const dot=$("liveDot"),txt=$("liveText");if(!dot||!txt)return;const ok=health(d);dot.className="dot "+(ok?"ok":"bad");txt.textContent=ok?"Victron live":!d?"Collector unavailable":"Connection degraded"}
 function classify(d){
  if(!d||!health(d))return{key:"degraded",title:"System Degraded",sub:"Bluetooth or collector data is unavailable",color:"var(--red)"};
  const s=Number(d.solar_power)||0,b=Number(d.battery_power)||0,l=Number(d.system_load)||0;
  if(s>1&&b>1)return{key:"solar-surplus",title:"Solar Charging + Usage",sub:`Solar is running the load and charging the battery`,color:"var(--green)"};
  if(s>1&&b<-1)return{key:"solar-assist",title:"Solar Assist",sub:"Solar and battery are sharing the connected load",color:"var(--yellow)"};
  if(s>1&&Math.abs(b)<=1)return{key:"solar-balanced",title:"Solar Balanced",sub:"Solar production closely matches system usage",color:"var(--cyan)"};
  if(s<=1&&b<-1)return{key:"battery-only",title:"Battery-Only Operation",sub:"No active charging source; the battery is carrying the load",color:"var(--purple)"};
  if(s<=1&&Math.abs(l)<=1)return{key:"standby",title:"Low-Power Standby",sub:"The system is nearly idle",color:"var(--blue)"};
  return{key:"idle",title:"System Idle",sub:"Waiting for a clear power-flow state",color:"var(--muted)"}
 }
 function clock(){const d=new Date();set("clock",d.toLocaleTimeString([],{hour:"numeric",minute:"2-digit",second:"2-digit"}));set("date",d.toLocaleDateString([],{weekday:"long",month:"long",day:"numeric"}))}
 function draw(canvas,series,opt={}){
  if(!canvas)return;const r=canvas.getBoundingClientRect(),dpi=window.devicePixelRatio||1;canvas.width=Math.max(300,r.width*dpi);canvas.height=Math.max(150,r.height*dpi);const c=canvas.getContext("2d");c.scale(dpi,dpi);const W=r.width,H=r.height,p={l:44,r:12,t:12,b:25};c.clearRect(0,0,W,H);
  const vals=series.flatMap(s=>(s.data||[]).filter(finite).map(Number));let lo=opt.min!==undefined?opt.min:(vals.length?Math.min(...vals):0),hi=opt.max!==undefined?opt.max:(vals.length?Math.max(...vals):1);if(opt.zero)lo=Math.min(0,lo);if(hi===lo){hi+=1;lo-=1}const pad=(hi-lo)*.08;hi+=pad;lo-=pad;
  c.strokeStyle="rgba(140,167,193,.13)";c.fillStyle="#8ca7c1";c.font="10px system-ui";
  for(let i=0;i<=4;i++){const y=p.t+(H-p.t-p.b)*i/4;c.beginPath();c.moveTo(p.l,y);c.lineTo(W-p.r,y);c.stroke();c.fillText((hi-(hi-lo)*i/4).toFixed(opt.decimals??0),3,y+3)}
  const count=Math.max(1,...series.map(s=>(s.data||[]).length));
  series.forEach(s=>{c.beginPath();c.strokeStyle=s.color||"#58a6ff";c.lineWidth=s.width||2;let started=false;(s.data||[]).forEach((v,i)=>{if(!finite(v))return;const x=p.l+(W-p.l-p.r)*(count===1?0:i/(count-1)),y=p.t+(hi-Number(v))/(hi-lo)*(H-p.t-p.b);if(!started){c.moveTo(x,y);started=true}else c.lineTo(x,y)});c.stroke()});
  if(opt.labels?.length){[0,Math.floor((opt.labels.length-1)/2),opt.labels.length-1].forEach((i,k)=>{const x=p.l+(W-p.l-p.r)*(opt.labels.length===1?0:i/(opt.labels.length-1));c.fillText(opt.labels[i]||"",x-(k===0?0:k===2?42:20),H-6)})}
 }
 function timeline(id,events){const host=$(id);if(!host)return;host.innerHTML=(events||[]).length?(events||[]).slice(0,12).map(e=>`<div class="list-item ${e.level||""}"><b>${title(e.code)}</b> · ${e.message||e.value_text||""}<time>${new Date(e.time||e._time||e.ts*1000).toLocaleString()}</time></div>`).join(""):`<div class="muted tiny">No recorded events in this time range.</div>`}
 function nav(active){qa(".nav a").forEach(a=>{if(a.dataset.page===active)a.classList.add("active")})}
 function start(fn,ms=2000){clock();setInterval(clock,1000);fn();setInterval(fn,ms);window.addEventListener("resize",()=>window.dispatchEvent(new Event("solar-resize")))}
 return{$,q,qa,n,power,energy,amps,volts,percent,duration,title,get,set,html,width,ring,health,updateStatus,classify,clock,draw,timeline,nav,start,finite}
})();
