// Run with Node 22+ and Chrome on an isolated synthetic-only dist copy.
const {createServer}=require('node:http');
const {readFileSync,existsSync,mkdtempSync,rmSync}=require('node:fs');
const {join}=require('node:path');
const {tmpdir}=require('node:os');
const {spawn}=require('node:child_process');
const assert=require('node:assert/strict');
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
const root=process.argv[2], chrome=process.argv[3];
let authenticated=false,pins=[];
function day(date){
 const start=Date.parse(date+'T05:00:00Z');
 const slots=Array.from({length:96},(_,i)=>{
 const time=new Date(start+i*900000).toISOString().replace('.000Z','+00:00');
 const end=new Date(start+(i+1)*900000).toISOString().replace('.000Z','+00:00');
 const label=String(Math.floor(i/4)).padStart(2,'0')+':'+String(i%4*15).padStart(2,'0');
 return {utc:time,end_utc:end,local:date+'T'+label+':00-05:00',label:label+' EST',chapter:i<24?0:i<48?1:i<68?2:3,state:i===1?'MISSING':i===2?'TRUE_ZERO':'VALID',quality:i===1?null:'near_real_time_unverified',known_dst_gap:false,kwh:i===1?null:i===2?'0':'0.25',kw:i===1?null:i===2?'0':'1',baseline:'0.25',baseline_n:10,baseline_spread:'0'};
 });
 const stats={expected:96,elapsed:96,recorded:95,missing:1,upcoming:0,zero:1,positive:94,kwh:'23.5',peak_kw:'1',peak_utc:slots[0].utc};
 const chapters=['Overnight','Morning','Afternoon','Evening'].map((name,index)=>{const s=slots.filter(x=>x.chapter===index),r=s.filter(x=>x.kwh!==null);return {...stats,name,index,expected:s.length,elapsed:s.length,recorded:r.length,kwh:String(r.reduce((a,x)=>a+Number(x.kwh),0))}});
 return {date,meter:'fixture-meter',revision:'fixture',as_of:'2026-12-07T17:00:00Z',slots,stats,chapters,comparison:{count:95,denominator:96,current:'23.5',prior:'24',percent:'-2.083'},pins,oldest:'2026-12-01',latest:'2026-12-07',meters:[{id:'fixture-meter',label:'Meter 1',oldest:'2026-12-01'}],source_age_seconds:300,source_collected_at:'2026-12-07T16:55:00Z',refresh_error:null,stale:false,historical_count:0,provisional_count:95};
}
const server=createServer(async(req,res)=>{
 const u=new URL(req.url,'http://localhost');const json=(x,status=200)=>{res.writeHead(status,{'content-type':'application/json'});res.end(JSON.stringify(x))};
 if(u.pathname==='/api/private/login'){authenticated=true;return json({csrf:'synthetic-only'})}
 if(u.pathname.startsWith('/api/private/')){
 if(!authenticated)return json({},401);
 if(u.pathname.endsWith('/session'))return json({csrf:'synthetic-only'});
 if(u.pathname.endsWith('/day'))return json(day(u.searchParams.get('day')||'2026-12-07'));
 if(u.pathname.endsWith('/logout')){authenticated=false;return json({ok:true})}
 if(u.pathname.endsWith('/pin')){let v='';for await(const c of req)v+=c;const p=JSON.parse(v);pins=pins.filter(x=>x.utc!==p.utc);if(req.method==='PUT')pins.push({...p,id:'synthetic-pin',created:'x',edited:'x'});return json({ok:true,id:'synthetic-pin'})}
 }
 const path=join(root,u.pathname.startsWith('/assets/')?u.pathname.slice(1):'index.html');
 if(!existsSync(path)){res.writeHead(404);return res.end()}
 res.writeHead(200,{'content-type':path.endsWith('.js')?'text/javascript':path.endsWith('.css')?'text/css':'text/html'});res.end(readFileSync(path));
});
(async()=>{
 await new Promise(r=>server.listen(0,'127.0.0.1',r));
 const profile=mkdtempSync(join(tmpdir(),'pulse-chrome-'));
 const p=spawn(chrome,['--headless=new','--disable-gpu','--no-first-run','--remote-debugging-port=0','--user-data-dir='+profile,'about:blank'],{stdio:'ignore'});
 try{
 const portfile=join(profile,'DevToolsActivePort');for(let i=0;i<150&&!existsSync(portfile);i++)await sleep(100);
 const port=readFileSync(portfile,'utf8').split('\n')[0];
 const tabs=await fetch('http://127.0.0.1:'+port+'/json').then(r=>r.json());
 const socket=new WebSocket(tabs.find(x=>x.type==='page').webSocketDebuggerUrl);
 await new Promise((r,j)=>{socket.onopen=r;socket.onerror=j});let id=0;const pending=new Map();
 socket.onmessage=e=>{let x=JSON.parse(e.data);if(x.id&&pending.has(x.id)){pending.get(x.id)(x);pending.delete(x.id)}};
 async function cdp(method,params={}){const n=++id;const r=await new Promise(r=>{pending.set(n,r);socket.send(JSON.stringify({id:n,method,params}))});if(r.error)throw Error(JSON.stringify(r.error));return r.result}
 async function js(expression){const r=await cdp('Runtime.evaluate',{expression,returnByValue:true,awaitPromise:true});if(r.exceptionDetails)throw Error(JSON.stringify(r.exceptionDetails));return r.result.value}
 async function wait(expression){for(let z=0;z<80;z++){if(await js(expression))return;await sleep(100)}throw Error('Timeout: '+expression)}
 async function click(label){await js(`[...document.querySelectorAll('button')].find(x=>x.textContent.trim()===${JSON.stringify(label)}||x.getAttribute('aria-label')===${JSON.stringify(label)}).click()`)}
 async function input(selector,value){await js(`(()=>{const e=document.querySelector(${JSON.stringify(selector)});Object.getOwnPropertyDescriptor(Object.getPrototypeOf(e),'value').set.call(e,${JSON.stringify(value)});e.dispatchEvent(new Event('input',{bubbles:true}));e.dispatchEvent(new Event('change',{bubbles:true}));})()`)}
 const url='http://127.0.0.1:'+server.address().port+'/private';
 await cdp('Page.navigate',{url});await wait("!!document.querySelector('#pa-password')");
 await input('#pa-password','synthetic-password');await click('Sign in');await wait("document.body.innerText.includes('23.50 kWh')");
 for(const width of [320,390,1100]){
 await cdp('Emulation.setDeviceMetricsOverride',{width,height:900,deviceScaleFactor:1,mobile:false});await sleep(200);
 const m=await js("({width:innerWidth,scroll:document.documentElement.scrollWidth,clock:document.querySelector('.pa-clock').getBoundingClientRect().toJSON()})");
 assert.equal(m.width,width);assert(m.scroll<=width,'horizontal overflow '+JSON.stringify(m));assert(Math.abs(m.clock.width-m.clock.height)<2);console.log('PASS viewport',width);
 }
 await click('Previous day');await wait("document.body.innerText.includes('Sunday, December 6, 2026')");
 await click('Next interval');await wait("document.body.innerText.includes('NULL · missing')");
 await click('Next interval');await wait("document.body.innerText.includes('Reported zero')");
 await input('textarea','synthetic note');await click('Save pin');await wait("document.body.innerText.includes('Pin saved privately.')");
 assert.equal(pins[0].text,'synthetic note');
 await click('Forensic voice');await wait("document.body.innerText.includes('23.50 kWh over 95 recorded intervals')");
 await click('Light mode');assert(await js("document.querySelector('.pa-shell').classList.contains('pa-light')"));
 await click('Remove pin');await wait("document.body.innerText.includes('Pin removed.')");assert.equal(pins.length,0);
 await click('Sign out');await wait("!!document.querySelector('#pa-password')");console.log('PASS synthetic login/date/interval/pin/voice/theme/logout');
 socket.close();
 }finally{p.kill();server.close();await sleep(400);try{rmSync(profile,{recursive:true,force:true})}catch{}}
})().catch(e=>{console.error(e);process.exitCode=1;server.close()});
