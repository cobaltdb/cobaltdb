'use strict';

// Offline checks for the example SDK; no server is required.
const test = require('node:test');
const assert = require('node:assert');
const Module = require('node:module');
const pkg = require('./package.json');
const sdk = require('./index.js');

test('exports the documented API', () => {
  for (const name of ['connect', 'createPool', 'Connection', 'Pool', 'CobaltDBError', 'VERSION']) {
    assert.ok(name in sdk, `missing export ${name}`);
  }
  assert.strictEqual(typeof sdk.connect, 'function');
  assert.strictEqual(typeof sdk.createPool, 'function');
});

test('VERSION matches package.json', () => {
  assert.strictEqual(sdk.VERSION, pkg.version);
});

test('reports a missing mysql2 peer dependency clearly', async (t) => {
  let hasMysql2 = true;
  try {
    require.resolve('mysql2/promise');
  } catch {
    hasMysql2 = false;
  }
  if (hasMysql2) {
    t.skip('mysql2 is installed; the missing-dependency path cannot be exercised');
    return;
  }
  await assert.rejects(sdk.connect({ host: '127.0.0.1', port: 1 }), sdk.CobaltDBError);
  assert.throws(() => sdk.createPool({}), sdk.CobaltDBError);
});

async function checkF54(i){
const options=[{}, {port:undefined}, {host:undefined,user:undefined,password:undefined,database:undefined,connectionLimit:undefined}, {host:'remote',port:4400,user:'reader',password:'pw',database:'app',connectionLimit:2,waitForConnections:false}][i];
let direct,pool;
const fake={createConnection:async c=>{direct=c;return{}},createPool:c=>{pool=c;return{}}};
const load=Module._load;Module._load=function(name,...args){if(name==='mysql2/promise')return fake;return load.call(this,name,...args)};
try{await sdk.connect(options);sdk.createPool(options)}finally{Module._load=load}
const defaults={host:'127.0.0.1',port:3307,user:'admin',password:'',database:''};
for(const [key,value] of Object.entries(defaults)){
const want=options[key]===undefined?value:options[key];if(direct[key]!==want||pool[key]!==want)return false;
}
return pool.connectionLimit===(options.connectionLimit===undefined?10:options.connectionLimit)&&pool.waitForConnections===(options.waitForConnections===undefined?true:options.waitForConnections);
}
test('audit F54 regression', async () => {
  for (let i = 0; i < 4; i++) assert.strictEqual(await checkF54(i), true, 'case ' + i);
});

async function checkF55(i){
let error;
if(i===1)error=new SyntaxError('broken driver');
if(i===2)error=Object.assign(new Error("Cannot find module 'driver-helper'"),{code:'MODULE_NOT_FOUND'});
if(i===3)error=new Error('driver initialization failed');
const load=Module._load;Module._load=function(name,...args){if(name==='mysql2/promise'){if(error)throw error;return{createConnection:async()=>({}),createPool:()=>({})}};return load.call(this,name,...args)};
try{
let direct,pool;try{direct=await sdk.connect()}catch(e){direct=e}
try{pool=sdk.createPool()}catch(e){pool=e}
return i===0 ? direct instanceof sdk.Connection&&pool instanceof sdk.Pool : direct===error&&pool===error;
}finally{Module._load=load}
}
test('audit F55 regression', async () => {
  for (let i = 0; i < 4; i++) assert.strictEqual(await checkF55(i), true, 'case ' + i);
});
