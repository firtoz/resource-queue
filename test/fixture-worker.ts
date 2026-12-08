// SPDX-License-Identifier: GPL-3.0-only
import { existsSync, writeFileSync } from "node:fs";

const [started, release, literal] = process.argv.slice(2);
if (started) {
  console.log(literal);
  writeFileSync(started, "");
}
const timer = setInterval(() => {
  if (release && existsSync(release)) clearInterval(timer);
}, 20);
