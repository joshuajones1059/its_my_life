import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { after,before,test } from "node:test";
import { chromium } from "playwright";

let browser,server,base;
before(async()=>{
 server=spawn(process.env.PULSE_PYTHON||"python",["-m","uvicorn","cloud_browser_fixture:app","--app-dir","tests","--host","127.0.0.1","--port","0","--no-access-log","--no-use-colors"],{stdio:["ignore","ignore","pipe"]});
 base=await new Promise((resolve,reject)=>{
   let output="";const timer=setTimeout(()=>reject(new Error(output||"Fixture did not start")),15000);
   server.once("error",e=>{clearTimeout(timer);reject(e)});
   server.once("exit",code=>{clearTimeout(timer);reject(new Error("Fixture exited "+code+" "+output))});
   server.stderr.on("data",chunk=>{output+=chunk;const url=output.match(/running on (http:\/\/127\.0\.0\.1:\d+)/)?.[1];if(url){clearTimeout(timer);resolve(url)}});
 });
 browser=await chromium.launch(process.env.PULSE_CHROME?{executablePath:process.env.PULSE_CHROME}:{});
});
after(async()=>{
 try{await browser?.close()}finally{if(server?.pid&&server.exitCode===null&&server.signalCode===null){const done=once(server,"exit");server.kill();await done}}
});
async function open(t){
 const page=await browser.newPage({viewport:{width:390,height:844}});
 page.setDefaultTimeout(10000);
 const errors=[];page.on("pageerror",e=>errors.push(e.message));
 t.after(async()=>{await page.close();assert.deepEqual(errors,[])});
 await page.goto(base+"/cloud-private");
 await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).waitFor();
 return page;
}
test("cloud view is concealed before a refresh, Clear view invalidates pending response",async t=>{
 const page=await open(t);let release,started;
 const pending=new Promise(r=>release=r),waiting=new Promise(r=>started=r);
 await page.route("**/api/private/refresh",async route=>{started();await pending;await route.continue()});
 await page.getByRole("button",{name:"Refresh",exact:true}).click();await waiting;
 await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).waitFor({state:"hidden"});
 await page.getByRole("button",{name:"Clear view"}).click();
 release();
 await page.getByRole("heading",{name:"Private view closed"}).waitFor();
 await page.waitForTimeout(500);
 assert.equal(await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).count(),0);
});
test("actual browser rejects a delayed response whose authority window expired",async t=>{
 const page=await open(t);
 await page.route("**/api/private/day",async route=>{
   const res=await route.fetch();const body=await res.json();body.valid_for_ms=100;
   await new Promise(r=>setTimeout(r,300));await route.fulfill({response:res,json:body});
 });
 await page.getByRole("button",{name:"Refresh",exact:true}).click();
 await page.getByText("Private data unavailable. Try Refresh.").waitFor();
 assert.equal(await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).count(),0);
});
test("pin save and remove through cloud application and real rendered interface",async t=>{
 const page=await open(t);
 await page.getByLabel("Choose Syracuse date").fill("2025-12-31");
 await page.getByRole("heading",{name:"Wednesday, December 31, 2025"}).waitFor();
 await page.getByLabel("Choose interval").selectOption("76");
 await page.getByRole("textbox",{name:"Note",exact:true}).fill("synthetic browser note");
 const saved=page.waitForResponse(r=>r.url().endsWith("/api/private/pin")&&r.request().method()==="PUT");
 const savedDay=page.waitForResponse(r=>r.url().endsWith("/api/private/day")&&r.status()===200);
 await page.getByRole("button",{name:"Save pin"}).click();
 assert.equal((await saved).status(),200);
 assert.equal((await (await savedDay).json()).pins[0].text,"synthetic browser note");
 await page.getByRole("heading",{name:"Wednesday, December 31, 2025"}).waitFor();
 await page.getByLabel("Choose interval").selectOption("76");
 assert.equal(await page.getByRole("textbox",{name:"Note",exact:true}).inputValue(),"synthetic browser note");
 const removed=page.waitForResponse(r=>r.url().endsWith("/api/private/pin")&&r.request().method()==="DELETE");
 const removedDay=page.waitForResponse(r=>r.url().endsWith("/api/private/day")&&r.status()===200);
 await page.getByRole("button",{name:"Remove pin"}).click();
 assert.equal((await removed).status(),200);
 assert.deepEqual((await (await removedDay).json()).pins,[]);
 await page.getByRole("heading",{name:"Wednesday, December 31, 2025"}).waitFor();
 await page.getByLabel("Choose interval").selectOption("76");
 assert.equal(await page.getByRole("textbox",{name:"Note",exact:true}).inputValue(),"");
});
test("pagehide conceals and clears private view; pageshow restores via fresh refresh",async t=>{
 const page=await open(t);
 await page.evaluate(()=>window.dispatchEvent(new PageTransitionEvent("pagehide")));
 await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).waitFor({state:"hidden"});
 assert.equal(await page.evaluate(()=>document.documentElement.classList.contains("pulse-concealed")),true);
 const restored=page.waitForResponse(r=>r.url().endsWith("/api/private/day")&&r.status()===200);
 await page.evaluate(()=>window.dispatchEvent(new PageTransitionEvent("pageshow")));
 assert.equal((await restored).status(),200);
 await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).waitFor({state:"visible"});
});
test("visibilitychange conceals and clears private view; visibility return refreshes",async t=>{
 const page=await open(t);
 await page.evaluate(()=>{
   window.__vis="hidden";
   Object.defineProperty(document,"visibilityState",{configurable:true,get:()=>window.__vis});
   document.dispatchEvent(new Event("visibilitychange"));
 });
 await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).waitFor({state:"hidden"});
 assert.equal(await page.evaluate(()=>document.documentElement.classList.contains("pulse-concealed")),true);
 const restored=page.waitForResponse(r=>r.url().endsWith("/api/private/day")&&r.status()===200);
 await page.evaluate(()=>{window.__vis="visible";document.dispatchEvent(new Event("visibilitychange"))});
 assert.equal((await restored).status(),200);
 await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).waitFor({state:"visible"});
});
test("rendered lease expiry conceals and clears private view",async t=>{
 const page=await open(t);
 await page.route("**/api/private/day",async route=>{
   const res=await route.fetch();const body=await res.json();body.valid_for_ms=600;
   await route.fulfill({response:res,json:body});
 });
 await page.getByRole("button",{name:"Refresh",exact:true}).click();
 await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).waitFor({state:"visible"});
 await page.waitForTimeout(1000);
 assert.equal(await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).count(),0);
 assert.equal(await page.evaluate(()=>document.documentElement.classList.contains("pulse-concealed")),true);
});
test("delayed pin mutation after Clear view does not resurrect private view",async t=>{
 const page=await open(t);
 await page.getByLabel("Choose Syracuse date").fill("2025-12-31");
 await page.getByRole("heading",{name:"Wednesday, December 31, 2025"}).waitFor();
 await page.getByLabel("Choose interval").selectOption("77");
 await page.getByRole("textbox",{name:"Note",exact:true}).fill("clear during pin");
 let release,started;
 const pending=new Promise(r=>release=r),waiting=new Promise(r=>started=r);
 await page.route("**/api/private/pin",async route=>{started();await pending;await route.continue()});
 await page.getByRole("button",{name:"Save pin"}).click();
 await waiting;
 await page.getByRole("button",{name:"Clear view"}).click();
 await page.getByRole("heading",{name:"Private view closed"}).waitFor();
 release();
 await page.waitForTimeout(500);
 assert.equal(await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).count(),0);
 assert.equal(await page.evaluate(()=>document.documentElement.classList.contains("pulse-concealed")),true);
});
test("visibility return during in-flight pin mutation queues one refresh after settlement",async t=>{
 const page=await open(t);
 await page.getByLabel("Choose Syracuse date").fill("2025-12-31");
 await page.getByRole("heading",{name:"Wednesday, December 31, 2025"}).waitFor();
 await page.getByLabel("Choose interval").selectOption("78");
 await page.getByRole("textbox",{name:"Note",exact:true}).fill("visibility during pin");
 let release,started;
 const pending=new Promise(r=>release=r),waiting=new Promise(r=>started=r);
 await page.route("**/api/private/pin",async route=>{started();await pending;await route.continue()});
 await page.getByRole("button",{name:"Save pin"}).click();
 await waiting;
 await page.evaluate(()=>{
   window.__vis="hidden";
   Object.defineProperty(document,"visibilityState",{configurable:true,get:()=>window.__vis});
   document.dispatchEvent(new Event("visibilitychange"));
 });
 await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).waitFor({state:"hidden"});
 let dayCalls=0;
 page.on("response",r=>{if(r.url().endsWith("/api/private/day")&&r.status()===200)dayCalls++});
 await page.evaluate(()=>{window.__vis="visible";document.dispatchEvent(new Event("visibilitychange"))});
 await page.waitForTimeout(200);
 assert.equal(dayCalls,0);
 const recovered=page.waitForResponse(r=>r.url().endsWith("/api/private/day")&&r.status()===200);
 release();
 assert.equal((await recovered).status(),200);
 await page.getByRole("heading",{name:"Daily orbit · 96 quarters"}).waitFor({state:"visible"});
 assert.equal(dayCalls,1);
});
