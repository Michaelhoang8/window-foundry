import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

function harness() {
  const source = readFileSync(
    new URL("../web/app.js", import.meta.url),
    "utf8",
  );
  const end = source.indexOf('$("#study-select").addEventListener');
  assert.ok(
    end > 0,
    "Exercise actual application functions before DOM registration",
  );
  const elements = new Map();
  const element = () => ({
    children: [],
    value: "",
    textContent: "",
    hidden: false,
    setAttribute() {},
    replaceChildren(...children) {
      this.children = children;
    },
    append(...children) {
      this.children.push(...children);
    },
  });
  const pending = [];
  const context = vm.createContext({
    document: {
      querySelector(selector) {
        if (!elements.has(selector)) elements.set(selector, element());
        return elements.get(selector);
      },
      createElement: element,
    },
    fetch(path) {
      return new Promise((resolve) =>
        pending.push({
          path,
          resolve: (value) => resolve({ ok: true, json: async () => value }),
        }),
      );
    },
  });
  vm.runInContext(source.slice(0, end), context);
  vm.runInContext("render = () => {};", context);
  const app = vm.runInContext(
    "({selectStudy,refreshList,time,temperature,inspect:()=>({study,snapshot,studies,selectionRevision})})",
    context,
  );
  return { app, pending, elements };
}

test("A late study response cannot replace the explicit later selection", async () => {
  const { app, pending } = harness();
  const first = app.selectStudy("first"),
    second = app.selectStudy("second");
  pending[1].resolve({ study: { id: "second" } });
  await second;
  pending[0].resolve({ study: { id: "first" } });
  await first;
  assert.equal(app.inspect().study, "second");
  assert.equal(app.inspect().snapshot.study.id, "second");
});

test("Stale list response cannot auto-select or replace the newer study list", async () => {
  const { app, pending } = harness();
  const old = app.refreshList();
  const selected = app.selectStudy("explicit");
  pending[1].resolve({ study: { id: "explicit" } });
  await selected;
  pending[0].resolve({ studies: [{ id: "old", config: '{"name":"Old"}' }] });
  await old;
  assert.equal(app.inspect().study, "explicit");
  assert.equal(app.inspect().snapshot.study.id, "explicit");
  assert.equal(pending.length, 2);
});

test("Time and missing temperature presentation do not use host local time or zero filling", () => {
  const { app } = harness();
  assert.equal(app.time(1719792000), "2024-07-01 00:00 UTC");
  assert.equal(app.temperature(null), "—");
  assert.equal(app.temperature(-123), "-12.3");
});
