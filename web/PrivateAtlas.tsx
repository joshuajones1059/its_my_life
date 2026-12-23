import { useCallback, useEffect, useLayoutEffect, useRef, useState, type FormEvent } from "react";
import "./private.css";

type Slot={utc:string;end_utc:string;local:string;label:string;chapter:number;state:"VALID"|"TRUE_ZERO"|"MISSING"|"UPCOMING";quality:string|null;known_dst_gap:boolean;kwh:string|null;kw:string|null;baseline:string|null;baseline_n:number;baseline_spread:string|null};
type Stats={expected:number;elapsed:number;recorded:number;missing:number;upcoming:number;zero:number;positive:number;kwh:string|null;peak_kw:string|null;peak_utc:string|null};
type PinFields = { tag: string; text: string };
type Memory = PinFields & { utc: string };
type Meter = { id: string; label: string; oldest: string };
type Day={authority_epoch?:string;valid_for_ms?:number;pin_generations?:Record<string,number>;date:string;meter:string;revision:string;as_of:string;stats:Stats;slots:Slot[];chapters:(Stats&{name:string;index:number})[];comparison:{count:number;denominator:number;current:string|null;prior:string|null;percent:string|null};pins:Memory[];oldest:string;latest:string;meters:Meter[];source_age_seconds:number;source_collected_at:string;refresh_error:string|null;stale:boolean;historical_count:number;provisional_count:number};
const tags=["Personal note","Cooking","Laundry","Outage (user report)","Other"];
const f=(v:string|null,n=2)=>v===null?"Unavailable":Number(v).toFixed(n);
const eastern=(v:string)=>new Intl.DateTimeFormat("en-US",{timeZone:"America/New_York",month:"short",day:"numeric",hour:"numeric",minute:"2-digit",timeZoneName:"short"}).format(new Date(v));
const dateName=(v:string)=>new Intl.DateTimeFormat("en-US",{timeZone:"UTC",weekday:"long",month:"long",day:"numeric",year:"numeric"}).format(new Date(v+"T12:00:00Z"));
const stepDate=(d:string,n:number)=>{const x=new Date(d+"T12:00:00Z");x.setUTCDate(x.getUTCDate()+n);return x.toISOString().slice(0,10)};
async function call<T>(path:string,init?:RequestInit):Promise<T>{
 const r=await fetch("/api/private/"+path,{...init,cache:"no-store",credentials:"same-origin"});
 if(!r.ok)throw new Error(String(r.status));return r.json() as Promise<T>;
}
function Orbit({day,index,onSelect,focus}:{day:Day;index:number;onSelect:(i:number)=>void;focus:number|null}){
 const n=day.slots.length,max=Math.max(.25,...day.slots.map(s=>Number(s.kwh||0)));
 const p=(r:number,a:number)=>[160+Math.sin(a)*r,160-Math.cos(a)*r].join(" ");
 const wedge=(inner:number,outer:number,a:number,b:number)=>"M "+p(inner,a)+" L "+p(outer,a)+" A "+outer+" "+outer+" 0 0 1 "+p(outer,b)+" L "+p(inner,b)+" A "+inner+" "+inner+" 0 0 0 "+p(inner,a)+" Z";
 return <svg className="pa-clock" viewBox="0 0 320 320" aria-label="Daily electricity orbit; select a quarter using the interval picker" role="img">
  <defs><pattern id="pa-hatch" width="5" height="5" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><path d="M 0 0 L 0 5" stroke="currentColor" strokeWidth="2" opacity=".6"/></pattern></defs>
  <circle cx="160" cy="160" r="128" fill="none" stroke="currentColor" opacity=".22" strokeDasharray="2 4"/>
  {day.slots.map((s,i)=>{const a=i*2*Math.PI/n+.006,b=(i+1)*2*Math.PI/n-.006;const outer=s.state==="VALID"?92+35*Number(s.kwh)/max:s.state==="TRUE_ZERO"?95:126;
   return <path key={s.utc} d={wedge(88,outer,a,b)} className={"pa-wedge pa-"+s.state.toLowerCase()+(s.quality==="near_real_time_unverified"?" pa-provisional":"")} fill={s.state==="MISSING"?"url(#pa-hatch)":undefined} stroke={i===index?"var(--pa-highlight)":undefined} strokeWidth={i===index?2:0} opacity={focus!==null&&s.chapter!==focus ? .35 : 1} onClick={()=>onSelect(i)}><title>{s.label} · {s.kwh===null?s.state:f(s.kwh)+" kWh"}</title></path>})}
  {[0,6,12,18].map(h=>{const i=day.slots.findIndex(s=>s.local.slice(11,16)===String(h).padStart(2,"0")+":00");const a=i*2*Math.PI/n;return <text key={h} x={160+143*Math.sin(a)} y={160-143*Math.cos(a)} textAnchor="middle" dominantBaseline="middle" fontSize="11">{String(h).padStart(2,"0")}</text>})}
  <text x="160" y="152" textAnchor="middle" fontSize={day.stats.kwh===null?17:27} fontWeight="600">{f(day.stats.kwh)}</text>
  <text x="160" y="173" textAnchor="middle" fontSize="11">{day.stats.kwh===null?"NO READINGS":"RECORDED kWh"}</text>
  {n!==96&&<text x="160" y="192" textAnchor="middle" fontSize="10">{n===92?"02:00 clock change":"01:00 repeats EDT / EST"}</text>}
 </svg>
}
function PinEditor({ slot, existing, active, busy, cloud=false, onWrite }: {
 slot: Slot;
 existing: Memory | undefined;
 active: boolean;
 busy: boolean;
 cloud?: boolean;
 onWrite: (fields: PinFields, remove: boolean) => Promise<void>;
}) {
 const [draft, setDraft] = useState<Partial<PinFields>>({});
 const [status, setStatus] = useState("");
 const editVersion = useRef(0);
 const removing = useRef<PinFields | null>(null);
 const tag = draft.tag ?? existing?.tag ?? tags[0]!;
 const text = draft.text ?? existing?.text ?? "";

 function edit(field: keyof PinFields, value: string) {
   editVersion.current++;
   // A draft started during removal should keep both fields of the pin being replaced.
   const previousPin = removing.current;
   setDraft(current => ({ ...previousPin, ...current, [field]: value }));
   setStatus("");
 }

 async function save(remove = false) {
   const submitted = { tag, text };
   const version = editVersion.current;
   if (remove) removing.current = submitted;
   setStatus("");
   try {
     await onWrite(submitted, remove);
     if (editVersion.current === version) {
       setDraft({});
       setStatus(remove ? "Pin removed." : "Pin saved privately.");
     }
   } catch {
     if (editVersion.current === version) setStatus(cloud?"Pin outcome uncertain; reload authorized data.":"Pin action failed; your draft was retained.");
   } finally {
     removing.current = null;
   }
 }

 return <section className="pa-card">
   <h2>Pin a memory</h2>
   <p>{slot.label} · user recollection, not an inferred cause</p>
   {cloud&&<p className="pa-muted">Save before automatic private-view revalidation; unsaved drafts are cleared.</p>}
   <label>Tag<select disabled={!active||(cloud&&busy)} value={tag} onChange={e => edit("tag", e.target.value)}>
     {tags.map(option => <option key={option}>{option}</option>)}
   </select></label>
   <label>Note<textarea disabled={!active||(cloud&&busy)} value={text} maxLength={500} onChange={e => edit("text", e.target.value)} /></label>
   <div className="pa-actions">
     <button disabled={busy || !active || slot.state === "UPCOMING"} onClick={() => void save()}>Save pin</button>
     <button disabled={busy || !active || !existing} onClick={() => void save(true)}>Remove pin</button>
   </div>
   <p role="status">{status}</p>
 </section>;
}

export function PrivateAtlas({cloud=false}:{cloud?:boolean}){
 const [csrf,setCsrf]=useState("");const [ready,setReady]=useState(false);const [password,setPassword]=useState("");const [loginError,setLoginError]=useState("");
 const [day,setDay]=useState<Day>();const [date,setDate]=useState("");const [meter,setMeter]=useState("");const [error,setError]=useState("");const [busy,setBusy]=useState(false);
 const [selected,setSelected]=useState("");const [focus,setFocus]=useState<number|null>(null);const [forensic,setForensic]=useState(false);const [light,setLight]=useState(false);
 const [pinBusy,setPinBusy]=useState(false);
 const requestSeq=useRef(0);
 const cloudDeadline=useRef({mono:0,wall:0});
 const hidden=useRef(cloud&&document.visibilityState!=="visible");
 const cloudSession=useRef(true);
 const pinFlight=useRef(false);
 const pendingRefresh=useRef(false);
 const pending=useRef<{key:string;operation:string} | null>(null);
 const clearCloud=useCallback((reset=false)=>{if(!cloud)return;document.documentElement.classList.add("pulse-concealed");requestSeq.current++;cloudDeadline.current={mono:0,wall:0};pending.current=null;pendingRefresh.current=false;setDay(undefined);setBusy(false);setSelected("");setFocus(null);if(reset){setDate("");setMeter("")}},[cloud]);
 useLayoutEffect(()=>{
   if(!cloud)return;
   const d=cloudDeadline.current;
   if(day&&cloudSession.current&&!hidden.current&&d.mono>performance.now()&&d.wall>Date.now())document.documentElement.classList.remove("pulse-concealed");
   else document.documentElement.classList.add("pulse-concealed");
   return()=>document.documentElement.classList.remove("pulse-concealed");
 },[cloud,day]);
 useEffect(()=>{
   if(!cloud)return;
   const guard=()=>{const d=cloudDeadline.current;if(d.mono&&(performance.now()>=d.mono||Date.now()>=d.wall))clearCloud()};
   const conceal=()=>{hidden.current=true;clearCloud(true)};
   const visibility=()=>{if(document.visibilityState!=="visible")conceal();else{hidden.current=false;if(pinFlight.current)pendingRefresh.current=true;else void refreshRef.current()}};
   const show=()=>{hidden.current=document.visibilityState!=="visible";if(!hidden.current){if(pinFlight.current)pendingRefresh.current=true;else void refreshRef.current()}};
   const t=window.setInterval(guard,250);
   document.addEventListener("visibilitychange",visibility);window.addEventListener("pagehide",conceal);window.addEventListener("pageshow",show);
   return()=>{clearInterval(t);document.removeEventListener("visibilitychange",visibility);window.removeEventListener("pagehide",conceal);window.removeEventListener("pageshow",show)};
 },[cloud,clearCloud]);
 const refreshRef=useRef<()=>Promise<void>>(async()=>{});
 useEffect(()=>{void call<{csrf:string}>("session").then(r=>setCsrf(r.csrf)).catch(()=>{}).finally(()=>setReady(true))},[]);
 async function login(e:FormEvent){e.preventDefault();setLoginError("");try{const r=await call<{csrf:string}>("login",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({password})});setCsrf(r.csrf);setPassword("")}catch(err){setLoginError(String(err).includes("429")?"Too many attempts; try again in a minute.":"Sign in failed.")}}
 const refresh=useCallback(async()=>{if(!csrf)return;
 if(cloud){
   if(!cloudSession.current||hidden.current||pinFlight.current)return;
   // Hide and discard prior private data before a provider observation can revoke its lease.
   clearCloud();
 }
 const seq=++requestSeq.current;setBusy(true);try{
 const q=new URLSearchParams();if(date)q.set("day",date);if(meter)q.set("meter",meter);
 if(cloud){
   if(hidden.current||!cloudSession.current)return;
   // An explicit bounded check; the service skips fresh leases. Never rely on cached errors.
   await call("refresh",{method:"POST",headers:{"X-Pulse-CSRF":csrf}});
   if(seq!==requestSeq.current||hidden.current||!cloudSession.current)return;
 }
 const started=performance.now(),wallStarted=Date.now();
 const data=cloud?await call<Day>("day",{method:"POST",headers:{"Content-Type":"application/json","X-Pulse-CSRF":csrf},body:JSON.stringify({day:date||null,meter:meter||null})}):await call<Day>("day?"+q.toString());if(seq!==requestSeq.current)return;
 if(cloud){
   const ttl=data.valid_for_ms;
   if(!cloudSession.current||hidden.current||typeof ttl!=="number"||!Number.isFinite(ttl)||ttl<=0||ttl>295000||performance.now()>=started+ttl||Date.now()>=wallStarted+ttl||!data.authority_epoch||!data.pin_generations)throw new Error("Authority expired");
   cloudDeadline.current={mono:started+ttl,wall:wallStarted+ttl};
 }
 setDay(data);setError("");
 setSelected(old=>data.slots.some(s=>s.utc===old)?old:data.slots[0]!.utc)
 }catch(err){if(seq!==requestSeq.current)return;if(cloud){clearCloud();setError("Private data unavailable. Try Refresh.");if(String(err).includes("401")){cloudSession.current=false;setCsrf("")}}else if(String(err).includes("401")){setCsrf("");setDay(undefined)}else setError("Refresh failed. Previously loaded values remain visible, if available.")}finally{if(seq===requestSeq.current)setBusy(false)}},[csrf,date,meter,cloud,clearCloud]);
 useLayoutEffect(()=>{refreshRef.current=refresh},[refresh]);
 useEffect(()=>{void refresh();const timer=window.setInterval(()=>void refresh(),60000);return()=>{clearInterval(timer);requestSeq.current++}},[refresh]);
 const i=day?Math.max(0,day.slots.findIndex(s=>s.utc===selected)):0;const slot=day?.slots[i];const anchor=day&&slot?day.meter+":"+slot.utc:"";
 const existing=day?.pins.find(p=>p.utc===slot?.utc);
 const requestedDate = date || day?.latest;
 const requestedMeter = meter || day?.meter;
 const oldest = day?.meters.find(item => item.id === requestedMeter)?.oldest;
 const activeAnchor = day && requestedDate === day.date && requestedMeter === day.meter ? anchor : "";
 const currentView = useRef({ csrf, refresh, requestedDate, requestedMeter });
 useLayoutEffect(() => {
   currentView.current = { csrf, refresh, requestedDate, requestedMeter };
 }, [csrf, refresh, requestedDate, requestedMeter]);
 function choose(j:number){if(!day)return;const s=day.slots[j];if(s){setSelected(s.utc);setFocus(s.chapter)}}
 function showToday() {
   setFocus(null);
   if (date) setDate("");
   else void refresh();
 }
 function switchMeter(id: string) {
   const next = day?.meters.find(item => item.id === id);
   if (!next) return;
   setDate(current => current && current < next.oldest ? next.oldest : current);
   setMeter(id);
   setFocus(null);
 }
 async function writePin(fields: PinFields, remove: boolean) {
   if (!day || !slot || !activeAnchor) {if(cloud)throw new Error("View changed");return;}
   if(cloud&&(!cloudSession.current||hidden.current||pinFlight.current||performance.now()>=cloudDeadline.current.mono||Date.now()>=cloudDeadline.current.wall)){clearCloud();throw new Error("Authority expired")}
   const target = { meter: day.meter, utc: slot.utc, ...fields };
   const expected=day.pin_generations?.[slot.utc]??0;
   const key=JSON.stringify([day.authority_epoch,target,expected,remove]);
   if(cloud&&pending.current?.key!==key)pending.current={key,operation:crypto.randomUUID().replaceAll("-","")};
   const body=cloud?{...target,epoch:day.authority_epoch,expected,operation:pending.current!.operation}:target;
   const seq=requestSeq.current;
   if(cloud)pinFlight.current=true;
   setPinBusy(true);
   try {
     await call("pin", {
       method: remove ? "DELETE" : "PUT",
       headers: { "Content-Type": "application/json", "X-Pulse-CSRF": csrf },
       body: JSON.stringify(body),
     });
     if(cloud){
       pending.current=null;
       pinFlight.current=false;
       if(!cloudSession.current||hidden.current||seq!==requestSeq.current)return;
       clearCloud();
       await refreshRef.current();
       return;
     }
     const view = currentView.current;
     if (view.csrf !== csrf) return;
     // The loaded day may still be visible when navigation is waiting for a response.
     setDay(current => {
       if (current?.date !== day.date || current.meter !== target.meter) return current;
       const pins = current.pins.filter(pin => pin.utc !== target.utc);
       return { ...current, pins: remove ? pins : [...pins, { utc: target.utc, ...fields }] };
     });
     if (view.requestedDate === day.date && view.requestedMeter === target.meter) {
       void view.refresh();
     }
   } catch(err) {
     if(cloud&&cloudSession.current&&!hidden.current&&seq===requestSeq.current){clearCloud();setError("Pin outcome not displayed. Refresh before editing again.");}
     throw err;
   } finally {
     if(cloud){
       pinFlight.current=false;
       if(pendingRefresh.current){
         pendingRefresh.current=false;
         if(cloudSession.current&&!hidden.current)void refreshRef.current();
       }
     }
     setPinBusy(false);
   }
 }
 async function logout(){
   if(cloud){cloudSession.current=false;clearCloud(true);setCsrf("");setPassword("");try{await call("logout",{method:"POST",headers:{"X-Pulse-CSRF":csrf}})}catch{/* view remains closed */}return;}
   try{await call("logout",{method:"POST",headers:{"X-Pulse-CSRF":csrf}});requestSeq.current++;setCsrf("");setDay(undefined);setDate("");setMeter("");setPassword("")}catch{setError("Sign-out failed; retry.")}
 }
 const c=day?.comparison;
 return <main className={"pa-shell"+(light?" pa-light":"")}>
 <header className="pa-head"><div><span className="pa-kicker">its_my_life / electricity</span><h1>Pulse Atlas ✳</h1></div><div className="pa-actions"><button onClick={()=>setLight(!light)}>{light?"Dark":"Light"} mode</button>{csrf&&<button onClick={()=>void logout()}>{cloud?"Clear view":"Sign out"}</button>}</div></header>
 {!ready?<p>Checking private session…</p>:!csrf&&cloud?<section className="pa-card"><h2>Private view closed</h2><p>Reload to reopen through Google sign-in.</p><button onClick={()=>window.location.reload()}>Reopen</button></section>:!csrf?<section className="pa-card"><h2>Private dashboard</h2><p>Sign in to explore your electricity diary.</p><form onSubmit={login}><label htmlFor="pa-password">Access password</label><input id="pa-password" type="password" autoComplete="current-password" value={password} onChange={e=>setPassword(e.target.value)} required/><button type="submit">Sign in</button>{loginError&&<p role="alert">{loginError}</p>}</form></section>:<>
 <section className="pa-card"><div className="pa-kicker">{cloud?"Cloud feasibility · synthetic electricity":"Private development · recorded electricity"}</div><h2 data-pulse-sensitive={cloud&&day?"true":undefined}>{day?dateName(day.date):"Loading day…"}</h2>
 <div className="pa-actions"><button aria-label="Previous day" disabled={!day||busy||(cloud&&pinBusy)||day.date===day.oldest} onClick={()=>{if(day)setDate(stepDate(day.date,-1));setFocus(null)}}>←</button><input data-pulse-sensitive={cloud?"true":undefined} aria-label="Choose Syracuse date" disabled={cloud&&pinBusy} type="date" value={date||day?.date||""} min={oldest} max={day?.latest} onChange={e=>{if(e.currentTarget.value && !e.currentTarget.validity.valid)return;setDate(e.currentTarget.value);setFocus(null)}}/><button aria-label="Next day" disabled={!day||busy||(cloud&&pinBusy)||day.date===day.latest} onClick={()=>{if(day)setDate(stepDate(day.date,1));setFocus(null)}}>→</button><button onClick={showToday} disabled={cloud&&pinBusy}>Today</button><button onClick={()=>void refresh()} disabled={busy||(cloud&&pinBusy)}>Refresh</button></div>
 {day&&day.meters.length>1&&<label data-pulse-sensitive={cloud?"true":undefined}>Meter <select disabled={cloud&&pinBusy} value={requestedMeter} onChange={e=>switchMeter(e.target.value)}>{day.meters.map(m=><option key={m.id} value={m.id}>{m.label}</option>)}</select></label>}
 {error&&<p className="pa-warning" role="alert">{error}</p>}
 {day&&<div data-pulse-sensitive={cloud?"true":undefined}><p className={day.stale?"pa-warning":"pa-muted"}>{day.stale?"Stale snapshot · ":""}{day.refresh_error?"Retained meter data collected ":"Meter data collected "}{eastern(day.source_collected_at)} · auto-refresh every minute · {Math.floor(day.source_age_seconds/60)} min old</p>{day.refresh_error&&<p className="pa-warning" role="alert">{day.refresh_error}</p>}<div className="pa-metrics">{[["Recorded energy",f(day.stats.kwh)+(day.stats.kwh===null?"":" kWh")],["Coverage",day.stats.recorded+"/"+day.stats.elapsed],["Observed peak",f(day.stats.peak_kw)+(day.stats.peak_kw===null?"":" kW")]].map(([k,v])=><div key={k}><strong>{v}</strong><span>{k}</span></div>)}</div><p>{day.provisional_count} provisional · {day.historical_count} historical AMI · {day.stats.missing} missing · {day.stats.upcoming} upcoming</p><button onClick={()=>setForensic(!forensic)} aria-pressed={forensic}>{forensic?"Inventive":"Forensic"} voice</button><p aria-live="polite">{day.stats.kwh===null?"No recorded energy; missing does not mean zero.":forensic?f(day.stats.kwh)+" kWh over "+day.stats.recorded+" recorded intervals; "+day.stats.zero+" reported zero.":"Your home recorded "+f(day.stats.kwh)+" kWh across "+day.stats.recorded+" quarters. The orbit tells the rest."}</p></div>}
 </section>
 {day&&slot&&<div className="pa-grid" data-pulse-sensitive={cloud?"true":undefined}><section className="pa-card"><h2>Daily orbit · {day.stats.expected} quarters</h2><Orbit day={day} index={i} onSelect={choose} focus={focus}/><p className="pa-muted">Green: historical AMI · amber: provisional · violet: reported zero · hatch: missing · gray: upcoming</p><div className="pa-readout" aria-live="polite"><strong>{slot.label} ({slot.local.slice(-6)})</strong><p>{slot.state==="MISSING"?"NULL · missing":slot.state==="UPCOMING"?"Upcoming":slot.state==="TRUE_ZERO"?"Reported zero": "Recorded"} · {f(slot.kwh)}{slot.kwh!==null?" kWh · "+f(slot.kw)+" kW":""}</p><p className="pa-muted">{slot.quality==="near_real_time_unverified"?"Provisional NRT":slot.quality==="ami_historical_15min"?"Historical AMI (not billing verified)":slot.known_dst_gap?"Known DST gap":"No observation"} · UTC {slot.utc}</p><p>{f(slot.baseline)} {slot.baseline!==null?"kWh":""} positive historical median · {slot.baseline_n} reference dates</p></div><div className="pa-actions"><button aria-label="Previous interval" disabled={i===0} onClick={()=>choose(i-1)}>←</button><select aria-label="Choose interval" value={i} onChange={e=>choose(Number(e.target.value))}>{day.slots.map((s,j)=><option key={s.utc} value={j}>{s.label} ({s.local.slice(-6)})</option>)}</select><button aria-label="Next interval" disabled={i===day.slots.length-1} onClick={()=>choose(i+1)}>→</button></div></section>
 <div className="pa-stack"><section className="pa-card"><h2>Four chapters</h2>{day.chapters.map(ch=><button className="pa-chapter" aria-pressed={focus===ch.index} key={ch.index} onClick={()=>choose(day.slots.findIndex(s=>s.chapter===ch.index))}><span>{ch.name}<small>{ch.recorded}/{ch.elapsed} observed</small></span><strong>{f(ch.kwh)}{ch.kwh!==null?" kWh":""}</strong></button>)}</section>
 <section className="pa-card"><h2>Same time, last week</h2><p>{c!.count}/{c!.denominator} matched quarters · {f(c!.current)} vs {f(c!.prior)}{c!.current!==null&&c!.prior!==null?" kWh":""}</p><p>{c!.percent===null?"Percent unavailable":Number(c!.percent).toFixed(1)+"% matched change"}</p><small>Includes recorded provisional values; subject to correction. Not a whole-week conclusion.</small></section>
 <PinEditor key={activeAnchor} slot={slot} existing={existing} active={!!activeAnchor} busy={pinBusy} cloud={cloud} onWrite={writePin} /><section className="pa-card"><h2>Ledger / weather</h2><p>Rate unavailable. Weather, calibrated mood scores and appliance inference are not connected.</p></section></div></div>}
 </>}
 </main>
}
