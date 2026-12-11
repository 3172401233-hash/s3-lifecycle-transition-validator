#!/usr/bin/env node
import { main } from "./src/cli.js";

main(process.argv.slice(2))
  .then((exitCode) => {
    process.exitCode = exitCode ?? 0;
  })
  .catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
