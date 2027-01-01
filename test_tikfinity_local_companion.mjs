// Offline only. Start event and field paths are deliberately synthetic fixtures.
import test from "node:test";
import assert from "node:assert/strict";
import * as m from "./tikfinity_local_companion.mjs";

const START = "verifiedFixtureStart";
const env = {
  TIKFINITY_VERIFIED_LIVE_START_EVENTS: START,
  TIKFINITY_ROOM_ID_PATH: "data.roomId",
  TIKFINITY_CREATOR_PATH: "data.owner.uniqueId",
  DISCORD_LIVE_WEBHOOK_URL: "https://discord.com/api/webhooks/123/test-token",
  TIKFINITY_RELAY_CHANNEL_ID: "999",
  TIKFINITY_RELAY_GUILD_ID: "777",
  TIKFINITY_RELAY_WEBHOOK_ID: "123",
  GENERAL_CHANNEL_ID: "666",
};
const event = (name = START, room = "123456789", creator = "GFerryGoon") =>
  ({event:name, data:{roomId:room, owner:{uniqueId:creator}, comment:"private viewer message"}});
const config = () => new m.Config(env, true);
const response = (status, data) => ({status, json:async()=>data});
class StubLedger {
  constructor(data = {}) { this.data=data; }
  reserve(room) { if(Object.hasOwn(this.data,room))return false; this.data[room]="reserved"; return true; }
  record(room,status) { this.data[room]=status; }
}

test("default discovery only and dangerous triggers rejected", () => {
  assert.equal(new m.Config({}).sending,false);
  assert.equal(new m.Config({}).roomForStart(event()),null);
  assert.throws(()=>new m.Config({},true));
  for(const name of ["config","connected","websocket_connected","chat","gift","roomUser","streamEnd"]) {
    assert.throws(()=>new m.Config({...env,TIKFINITY_VERIFIED_LIVE_START_EVENTS:name},true));
  }
});

test("creator identity and stable room ID; never parse unsafe numeric ID",()=>{
  assert.equal(config().roomForStart(event(START,"123456789","@GFERRYGOON")),"123456789");
  assert.equal(config().roomForStart(event(START,"123456789","notgferrygoon")),null);
  assert.equal(config().roomForStart(event(START,null)),null);
  assert.equal(config().roomForStart(event(START,Number.MAX_SAFE_INTEGER+1)),null);
  assert.equal(config().roomForStart(event("connected")),null);
});

test("diagnostics only contain schema paths and recognized identity",()=>{
  const message=m.diagnostic(event());
  assert.match(message,/data\.roomId=<room id>/);
  assert.match(message,/data\.owner\.uniqueId=<expected creator handle>/);
  assert.doesNotMatch(message,/123456789|private viewer message|GFerryGoon/);
  assert.equal(m.diagnostic({event:"config",data:{events:[{secret:"do not print"}]}}),"event=config; configuration only");
  assert.deepEqual(m.frames("not JSON"),[]);
  assert.deepEqual(m.frames('{"event":"chat","data":{}}'),[{event:"chat",data:{}}]);
});

test("same stream dedupes across reconnect, end and restart; new room announces",async()=>{
  let count=0;
  const l=new StubLedger();
  const sender=async()=>{count++;return "relayed";};
  let companion=new m.Companion(config(),l,sender,()=>{});
  await companion.handle(event()); await companion.handle(event());
  await companion.handle(event("streamEnd")); await companion.handle(event());
  companion=new m.Companion(config(),new StubLedger(l.data),sender,()=>{});
  await companion.handle(event());
  assert.equal(count,1);
  await companion.handle(event(START,"123456790"));
  assert.equal(count,2);
});

test("dry run touches neither ledger nor Discord",async()=>{
  let calls=0;
  const c=new m.Companion(new m.Config(env),{reserve(){calls++;}},async()=>{calls++;},()=>{});
  await c.handle(event()); await c.handle(event());
  assert.equal(calls,0);
});

test("ambiguous post cannot duplicate and failed reservation stops send",async()=>{
  let count=0;
  const l=new StubLedger();
  let companion=new m.Companion(config(),l,async()=>{count++;return "delivery_uncertain";},()=>{});
  await companion.handle(event()); await companion.handle(event());
  assert.equal(count,1); assert.equal(l.data["123456789"],"delivery_uncertain");
  companion=new m.Companion(config(),{reserve(){throw new Error("disk");}},async()=>{count++;},()=>{});
  await assert.rejects(companion.handle(event()));
  assert.equal(count,1);
});

test("verify exact webhook, guild and private channel; relay contains no ping",async()=>{
  assert.equal(await m.verifyChannel(config(),async()=>response(200,{channel_id:"888"})),false);
  assert.equal(await m.verifyChannel(config(),async()=>response(200,{channel_id:"999",guild_id:"777",id:"123"})),true);
  let seen;
  const result=await m.sendRelay(config(),"123456789",async(url,options)=>{
    seen={url,options}; return response(200,{id:"88",mention_everyone:false});
  });
  assert.equal(result,"relayed");
  assert.match(seen.url,/\?wait=true$/); assert.equal(seen.options.redirect,"error");
  const payload=JSON.parse(seen.options.body);
  assert.deepEqual(payload.allowed_mentions,{parse:[]});
  assert.doesNotMatch(payload.content,/@everyone|https:\/\//);
  const relay=JSON.parse(payload.content);
  assert.deepEqual(relay,{version:1,event:"tiktok_live_start",creator:"gferrygoon",room_id:"123456789",observed_at:relay.observed_at});
  assert.ok(Math.abs(Date.now()/1000-relay.observed_at)<5);
});

test("only rate-limit response retries; uncertain timeout never retried",async()=>{
  let count=0;
  assert.equal(await m.sendRelay(config(),"123456789",async()=>{
    count++; return count===1?response(429,{retry_after:0}):response(200,{id:"88",mention_everyone:false});
  },async()=>{}),"relayed");
  assert.equal(count,2);
  count=0;
  assert.equal(await m.sendRelay(config(),"123456789",async()=>{count++;throw new Error("timeout");}),"delivery_uncertain");
  assert.equal(count,1);
});

test("relay refuses a General webhook or wrong webhook ID",()=>{
  assert.throws(()=>new m.Config({...env,GENERAL_CHANNEL_ID:"999"},true));
  assert.throws(()=>new m.Config({...env,TIKFINITY_RELAY_WEBHOOK_ID:"456"},true));
});

test("reject external or ambiguous webhook domains or insecure URLs",()=>{
  for(const url of ["http://discord.com/api/webhooks/1/token","https://discord.com.evil.example/api/webhooks/1/token","https://user@discord.com/api/webhooks/1/token","https://discord.com/api/webhooks/1/token?redirect=true"])assert.equal(m.validWebhook(url),false);
});
