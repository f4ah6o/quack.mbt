import {loadCore, parseStepDelayMs} from './runtime.js';
import {attachPort} from './transports.js';

const params = new URL(self.location.href).searchParams;
const target = params.get('target');
const stepDelayMs = parseStepDelayMs(params.get('stepDelayMs'));
const database = loadCore(target).then(core => {
  core.run(5, crypto.randomUUID());
  setInterval(() => core.run(7), 1000);
  return core;
});

self.onconnect = async ({ports: [port]}) => {
  try {
    attachPort(port, await database, {stepDelayMs});
  } catch (error) {
    port.onmessage = ({data}) => port.postMessage({
      cancel: Boolean(data?.cancel),
      seq: data?.seq,
      error: error.message,
    });
    port.start();
  }
};
