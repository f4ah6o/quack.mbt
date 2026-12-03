import {limit, serve} from './runtime.js';

const timeoutMs = 5000;
const leaseMs = 35000;
const peerLimit = 32;

function validRequest(message) {
  return Number.isSafeInteger(message.seq) && message.seq > 0 &&
    message.bytes instanceof Uint8Array && message.bytes.length <= limit;
}

export function attachPort(port, core) {
  let last = 0;
  port.onmessage = ({data}) => {
    if (!data || !validRequest(data) || data.seq <= last) return;
    last = data.seq;
    try {
      port.postMessage({seq: last, ...serve(core, data.bytes)});
    } catch (error) {
      port.postMessage({seq: last, error: error.message});
    }
  };
  port.start();
  return () => port.close();
}

export function startTabServer(room, core) {
  const channel = new BroadcastChannel(`quack-v3:${room}`);
  const id = crypto.randomUUID();
  const peers = new Map();
  const sweep = () => {
    const now = performance.now();
    for (const [key, peer] of peers) {
      if (now - peer.seen > leaseMs) peers.delete(key);
    }
    core.run(7);
  };
  const timer = setInterval(sweep, 1000);
  channel.onmessage = ({data}) => {
    if (!data || typeof data.from !== 'string' || data.from.length > 40 || data.from === id) return;
    if (data.kind === 'discover') {
      if (!peers.has(data.from) && peers.size >= peerLimit) return;
      if (!peers.has(data.from)) peers.set(data.from, {seen: performance.now(), last: 0});
      channel.postMessage({kind: 'offer', from: id, to: data.from});
      return;
    }
    const peer = peers.get(data.from);
    if (data.kind !== 'request' || data.to !== id || !peer ||
        performance.now() - peer.seen > leaseMs || !validRequest(data) || data.seq <= peer.last) return;
    peer.last = data.seq;
    peer.seen = performance.now();
    const reply = {kind: 'reply', from: id, to: data.from, seq: data.seq};
    try {
      channel.postMessage({...reply, ...serve(core, data.bytes)});
    } catch (error) {
      channel.postMessage({...reply, error: error.message});
    }
  };
  return () => {
    channel.postMessage({kind: 'closing', from: id});
    clearInterval(timer);
    channel.close();
    core.run(8);
  };
}

export function connectTransport(port, {broadcast = false, onLost = () => {}} = {}) {
  const id = crypto.randomUUID();
  let peer = null;
  let pending = null;
  let sequence = 0;
  let closed = false;
  const settle = (error, value) => {
    if (!pending) return;
    const {resolve, reject, timer} = pending;
    clearTimeout(timer);
    pending = null;
    if (error) reject(error);
    else resolve(value);
  };
  const close = () => {
    if (closed) return;
    closed = true;
    settle(new Error('Transport closed'));
    port.close();
  };
  const wait = (send, seq) => {
    if (closed || pending) throw new Error('Transport unavailable');
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        settle(new Error('Peer response timed out'));
        close();
        onLost();
      }, timeoutMs);
      pending = {resolve, reject, timer, seq};
      try {
        port.postMessage(send);
      } catch (error) {
        settle(error);
      }
    });
  };
  port.onmessage = ({data}) => {
    if (!data) return;
    if (broadcast) {
      if (data.kind === 'closing' && data.from === peer) {
        close();
        onLost();
        return;
      }
      if (data.to !== id) return;
      if (data.kind === 'offer' && !peer && pending?.seq === 0) {
        peer = data.from;
        settle(null);
        return;
      }
      if (data.from !== peer || data.kind !== 'reply') return;
    }
    if (!pending || data.seq !== pending.seq) return;
    if (data.error) {
      settle(new Error(data.error));
    } else if (data.bytes instanceof Uint8Array && data.bytes.length <= limit) {
      settle(null, data);
    }
  };
  port.start?.();
  return {
    ready: broadcast ? wait({kind: 'discover', from: id}, 0) : Promise.resolve(),
    exchange(bytes) {
      const seq = ++sequence;
      return wait({kind: 'request', from: id, to: peer, seq, bytes}, seq);
    },
    close,
  };
}
