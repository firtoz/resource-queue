// SPDX-License-Identifier: GPL-3.0-only
import { mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { stripTypeScriptTypes } from "node:module";

const source = new URL("../src/", import.meta.url);
const output = new URL("../dist/", import.meta.url);
mkdirSync(output, { recursive: true });
for (const file of readdirSync(source).filter((name) => name.endsWith(".mts"))) {
  const target = new URL(file.replace(/\.mts$/, ".mjs"), output);
  writeFileSync(target, stripTypeScriptTypes(readFileSync(new URL(file, source), "utf8")), {
    mode: 0o755,
  });
}
