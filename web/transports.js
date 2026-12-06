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

const QMUX_VERSION = 1;
const QMUX_HEADER_BYTES = 12;
const QMUX_OPEN = 1;
const QMUX_DATA = 2;
const QMUX_WINDOW_UPDATE = 3;
const QMUX_CLOSE = 4;
const QMUX_RESET = 5;
const QMUX_FLAG_END_MSG = 0x01;

function normalizeWsUrl(endpoint, defaultPath) {
  const url = new URL(endpoint);
  if (!['ws:', 'wss:'].includes(url.protocol) || url.username || url.password) {
    throw new Error('Enter a WS(S) Quack endpoint');
  }
  if (url.pathname === '/') url.pathname = defaultPath;
  return url;
}

export function encodeQMuxFrame({kind, endMsg = false, streamId, value = 0, payload = new Uint8Array(0)}) {
  const len = kind === QMUX_DATA ? payload.length : 0;
  const out = new Uint8Array(QMUX_HEADER_BYTES + len);
  const view = new DataView(out.buffer);
  out[0] = QMUX_VERSION;
  out[1] = kind;
  out[2] = endMsg ? QMUX_FLAG_END_MSG : 0;
  out[3] = 0;
  view.setUint32(4, streamId >>> 0, false);
  view.setUint32(8, (kind === QMUX_DATA ? len : value) >>> 0, false);
  if (len > 0) out.set(payload, QMUX_HEADER_BYTES);
  return out;
}

export function decodeQMuxFrame(bytes) {
  if (!(bytes instanceof Uint8Array) || bytes.length < QMUX_HEADER_BYTES) {
    throw new Error('Truncated QMux frame header');
  }
  if (bytes[0] !== QMUX_VERSION) throw new Error('Unsupported QMux version');
  const kind = bytes[1];
  const flags = bytes[2];
  if ((flags & 0xfe) !== 0 || bytes[3] !== 0) throw new Error('Invalid QMux flags');
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const streamId = view.getUint32(4, false);
  const value = view.getUint32(8, false);
  if (streamId === 0) throw new Error('QMux stream_id must be non-zero');
  const bodyLen = bytes.length - QMUX_HEADER_BYTES;
  if (kind === QMUX_DATA) {
    if (value !== bodyLen) throw new Error('QMux DATA length mismatch');
    return {
      kind,
      endMsg: (flags & QMUX_FLAG_END_MSG) !== 0,
      streamId,
      value,
      payload: bytes.subarray(QMUX_HEADER_BYTES),
    };
  }
  if (bodyLen !== 0) throw new Error('Unexpected payload on QMux control frame');
  return {kind, endMsg: (flags & QMUX_FLAG_END_MSG) !== 0, streamId, value, payload: new Uint8Array(0)};
}

export function connectWsTransport(endpoint, {onLost = () => {}} = {}) {
  const url = normalizeWsUrl(endpoint, '/quack/ws');
  const ws = new WebSocket(url);
  ws.binaryType = 'arraybuffer';
  let pending = null;
  let closed = false;
  let opened = false;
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
    settle(new Error('WebSocket transport closed'));
    if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
      ws.close(1000, 'client disconnect');
    }
  };
  const ready = new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      close();
      reject(new Error('WebSocket connection timed out'));
    }, timeoutMs);
    ws.onopen = () => {
      clearTimeout(timer);
      opened = true;
      resolve();
    };
    ws.onerror = () => {
      clearTimeout(timer);
      if (!opened) reject(new Error('WebSocket connection failed'));
    };
  });
  ws.onmessage = ({data}) => {
    if (!(data instanceof ArrayBuffer)) {
      settle(new Error('Expected binary WebSocket frame'));
      return;
    }
    const bytes = new Uint8Array(data);
    if (bytes.length > limit) {
      settle(new Error('WebSocket message exceeds byte budget'));
      return;
    }
    settle(null, {bytes, serverMs: null});
  };
  ws.onclose = () => {
    const wasOpen = opened && !closed;
    closed = true;
    settle(new Error('WebSocket peer disconnected'));
    if (wasOpen) onLost();
  };
  return {
    ready,
    exchange(bytes) {
      if (closed || !opened || pending) return Promise.reject(new Error('WebSocket transport unavailable'));
      if (!(bytes instanceof Uint8Array) || bytes.length > limit) {
        return Promise.reject(new Error('Message exceeds byte budget'));
      }
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          settle(new Error('WebSocket response timed out'));
          close();
          onLost();
        }, timeoutMs);
        pending = {resolve, reject, timer};
        try {
          ws.send(bytes);
        } catch (error) {
          settle(error);
        }
      });
    },
    close,
  };
}

export function connectQMuxWsTransport(
  endpoint,
  {initialWindow = 65536, maxFramePayload = 16384, onLost = () => {}} = {},
) {
  const url = normalizeWsUrl(endpoint, '/quack/qmux');
  const ws = new WebSocket(url);
  ws.binaryType = 'arraybuffer';
  let closed = false;
  let opened = false;
  let nextStreamId = 1;
  let defaultStreamId = null;
  const streams = new Map();
  const stats = {
    framesSent: 0,
    framesReceived: 0,
    wireBytesSent: 0,
    wireBytesReceived: 0,
    windowUpdatesSent: 0,
    windowUpdatesReceived: 0,
    backpressureStalls: 0,
  };

  const failAll = (error) => {
    for (const stream of streams.values()) {
      if (stream.pending) {
        clearTimeout(stream.pending.timer);
        stream.pending.reject(error);
        stream.pending = null;
      }
    }
  };
  const close = () => {
    if (closed) return;
    closed = true;
    failAll(new Error('QMux transport closed'));
    streams.clear();
    if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
      ws.close(1000, 'client disconnect');
    }
  };
  const sendFrame = (frame) => {
    const encoded = encodeQMuxFrame(frame);
    stats.framesSent += 1;
    stats.wireBytesSent += encoded.length;
    if (frame.kind === QMUX_WINDOW_UPDATE) stats.windowUpdatesSent += 1;
    ws.send(encoded);
  };
  const flushStream = (stream) => {
    while (stream.sendQueue.length > 0) {
      const head = stream.sendQueue[0];
      const remaining = head.bytes.length - head.offset;
      if (remaining === 0) {
        stream.sendQueue.shift();
        sendFrame({kind: QMUX_DATA, endMsg: true, streamId: stream.id, payload: new Uint8Array(0)});
        continue;
      }
      if (stream.sendWindow <= 0) {
        stats.backpressureStalls += 1;
        break;
      }
      const chunkLen = Math.min(remaining, maxFramePayload, stream.sendWindow);
      const slice = head.bytes.subarray(head.offset, head.offset + chunkLen);
      head.offset += chunkLen;
      stream.sendWindow -= chunkLen;
      const endMsg = head.offset >= head.bytes.length;
      if (endMsg) stream.sendQueue.shift();
      sendFrame({kind: QMUX_DATA, endMsg, streamId: stream.id, payload: slice});
    }
  };

  const openStream = () => {
    const id = nextStreamId;
    nextStreamId += 2;
    const stream = {
      id,
      sendWindow: initialWindow,
      recvWindow: initialWindow,
      sendQueue: [],
      recvChunks: [],
      recvLen: 0,
      pending: null,
    };
    streams.set(id, stream);
    sendFrame({kind: QMUX_OPEN, streamId: id, value: initialWindow});
    return id;
  };

  const closeStream = (streamId) => {
    const stream = streams.get(streamId);
    if (!stream) return;
    streams.delete(streamId);
    if (opened && !closed) sendFrame({kind: QMUX_CLOSE, streamId});
  };

  const ready = new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      close();
      reject(new Error('QMux WebSocket connection timed out'));
    }, timeoutMs);
    ws.onopen = () => {
      clearTimeout(timer);
      opened = true;
      defaultStreamId = openStream();
      resolve();
    };
    ws.onerror = () => {
      clearTimeout(timer);
      if (!opened) reject(new Error('QMux WebSocket connection failed'));
    };
  });

  ws.onmessage = ({data}) => {
    if (!(data instanceof ArrayBuffer)) {
      failAll(new Error('Expected binary WebSocket frame'));
      return;
    }
    const raw = new Uint8Array(data);
    stats.framesReceived += 1;
    stats.wireBytesReceived += raw.length;
    let frame;
    try {
      frame = decodeQMuxFrame(raw);
    } catch (error) {
      failAll(error);
      close();
      return;
    }
    const stream = streams.get(frame.streamId);
    if (!stream) return;
    if (frame.kind === QMUX_WINDOW_UPDATE) {
      stats.windowUpdatesReceived += 1;
      stream.sendWindow += frame.value;
      flushStream(stream);
      return;
    }
    if (frame.kind === QMUX_RESET || frame.kind === QMUX_CLOSE) {
      if (stream.pending) {
        clearTimeout(stream.pending.timer);
        stream.pending.reject(new Error(`QMux stream ${frame.streamId} closed`));
        stream.pending = null;
      }
      streams.delete(frame.streamId);
      return;
    }
    if (frame.kind === QMUX_DATA) {
      if (frame.payload.length > stream.recvWindow) {
        failAll(new Error('QMux peer exceeded receive flow-control window'));
        close();
        return;
      }
      if (stream.recvLen + frame.payload.length > limit) {
        failAll(new Error('QMux message exceeds byte budget'));
        close();
        return;
      }
      stream.recvWindow -= frame.payload.length;
      stream.recvChunks.push(frame.payload);
      stream.recvLen += frame.payload.length;
      if (frame.endMsg) {
        const result = new Uint8Array(stream.recvLen);
        let offset = 0;
        for (const chunk of stream.recvChunks) {
          result.set(chunk, offset);
          offset += chunk.length;
        }
        stream.recvChunks = [];
        stream.recvLen = 0;
        const delta = initialWindow - stream.recvWindow;
        if (delta > 0) {
          stream.recvWindow += delta;
          sendFrame({kind: QMUX_WINDOW_UPDATE, streamId: stream.id, value: delta});
        }
        if (stream.pending) {
          const {resolve, timer} = stream.pending;
          clearTimeout(timer);
          stream.pending = null;
          resolve({bytes: result, serverMs: null});
        }
      } else if (stream.recvWindow <= Math.floor(initialWindow / 2)) {
        const delta = initialWindow - stream.recvWindow;
        if (delta > 0) {
          stream.recvWindow += delta;
          sendFrame({kind: QMUX_WINDOW_UPDATE, streamId: stream.id, value: delta});
        }
      }
    }
  };

  ws.onclose = () => {
    const wasOpen = opened && !closed;
    closed = true;
    failAll(new Error('QMux WebSocket peer disconnected'));
    streams.clear();
    if (wasOpen) onLost();
  };

  return {
    ready,
    openStream,
    closeStream,
    stats: () => ({...stats}),
    exchange(bytes, {streamId = defaultStreamId} = {}) {
      if (closed || !opened) return Promise.reject(new Error('QMux transport unavailable'));
      const stream = streams.get(streamId);
      if (!stream || stream.pending) return Promise.reject(new Error('QMux stream unavailable'));
      if (!(bytes instanceof Uint8Array) || bytes.length > limit) {
        return Promise.reject(new Error('Message exceeds byte budget'));
      }
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          stream.pending = null;
          reject(new Error('QMux response timed out'));
          close();
          onLost();
        }, timeoutMs);
        stream.pending = {resolve, reject, timer};
        stream.sendQueue.push({bytes, offset: 0});
        try {
          flushStream(stream);
        } catch (error) {
          clearTimeout(timer);
          stream.pending = null;
          reject(error);
        }
      });
    },
    close,
  };
}

