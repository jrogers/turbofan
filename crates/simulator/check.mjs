// Runs the simulator's WebAssembly as the page does, without the page: node crates/simulator/check.mjs
// <turbofan_simulator.wasm>. The simulation itself is tested natively (src/sim/tests.rs); this is for
// what only the WebAssembly build can get wrong: that it needs nothing from the page, and that the
// state it writes reads back.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const module = new WebAssembly.Module(readFileSync(process.argv[2]));
assert.deepEqual(WebAssembly.Module.imports(module), []);

const wasm = new WebAssembly.Instance(module, {}).exports;
const text = (at, length) => new TextDecoder().decode(new Uint8Array(wasm.memory.buffer, at >>> 0, length));
const state = () => { const at = wasm.state(); return JSON.parse(text(at, wasm.state_len())); };
const answered = (s) => s.clients.reduce((sum, c) => sum + c.answered, 0);

wasm.start(1, 5);
wasm.advance(1_000_000);
const before = state();
assert.ok(before.leader > 0 && answered(before) > 0);
assert.ok(before.messages.every((m) => m.sent <= before.now && m.arrives >= before.now));
wasm.act(0, before.leader, 0);
assert.equal(state().nodes[before.leader - 1].role, "down");
wasm.advance(5_000_000);
const after = state();
assert.ok(after.leader > 0 && after.leader !== before.leader);
assert.ok(answered(after) > answered(before) + 50);
assert.equal(wasm.failure_len(), 0);
console.log("the simulator's WebAssembly works");
