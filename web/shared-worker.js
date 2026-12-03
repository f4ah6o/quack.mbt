import {loadCore} from './runtime.js';
import {attachPort} from './transports.js';

const target = new URL(self.location.href).searchParams.get('target');
const database = loadCore(target).then(core => {
  core.run(5, crypto.randomUUID());
  setInterval(() => core.run(7), 1000);
  return core;
});

self.onconnect = async ({ports: [port]}) => {
  try {
    attachPort(port, await database);
  } catch (error) {
    port.onmessage = ({data}) => port.postMessage({seq: data.seq, error: error.message});
    port.start();
  }
};
