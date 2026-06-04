// `Bun.fd` — Unix-socket fd handoff between unrelated processes via SCM_RIGHTS.
// Linux-only. `serve` is the receiver, `connect` the sender.

export function serve(options) {
  // Must stay non-async: codegen marks async builtins Private, but JSC's parser
  // only upgrades on a real await; the mismatch trips a RELEASE_ASSERT.
  const { validateObject, validateString, validateFunction } = require("internal/validators");
  validateObject(options, "options");
  validateString(options.unix, "options.unix");
  const socketHandler = options.socket;
  const onHandle = options.onHandle;
  if (onHandle !== undefined) validateFunction(onHandle, "options.onHandle");
  if (!socketHandler && !onHandle) {
    throw $ERR_MISSING_ARGS(["options.socket", "options.onHandle"]);
  }

  // accept_ipc_handle binds + listens, installs `adopt` as the global adopt
  // callback, and adopts the first peer as this VM's IPC channel; each fd later
  // forwarded over it fires `adopt`. Returns once listening, like Bun.listen.
  // closeIpcAdopt() (what close() calls) tears down the listen socket and channel.
  const acceptIpcHandle = $newZigFunction("ipc.zig", "acceptIpcHandle", 2);
  const closeAdopt = $newZigFunction("ipc.zig", "closeIpcAdopt", 0);
  const setRef = $newZigFunction("ipc.zig", "setIpcAdoptRef", 1);

  let adopt;
  if (socketHandler) {
    // Wrap each forwarded fd as a Bun.Socket. A failed adoption (EBADF) goes to
    // the handler's connectError, so one bad fd can't kill the receiver.
    adopt = (_message, fd) => {
      Bun.connect({ fd, socket: socketHandler }).catch(() => {});
    };
  } else {
    adopt = onHandle;
  }

  acceptIpcHandle(options.unix, adopt);

  return {
    unix: options.unix,
    close() {
      // Teardown is native (closeIpcAdopt()): listen socket pre-peer, adopted
      // channel post-peer. Idempotent.
      closeAdopt();
      return Promise.resolve();
    },
    ref() {
      setRef(true);
    },
    unref() {
      setRef(false);
    },
  };
}

export function connect(options) {
  const { validateObject, validateString } = require("internal/validators");
  validateObject(options, "options");
  validateString(options.unix, "options.unix");
  const intervalMs = options.retry?.intervalMs ?? 100;
  const maxMs = options.retry?.maxMs ?? 60_000;

  let socket = null;
  const channel = {
    send(message, handle, callback) {
      const fail = err => {
        if (callback) process.nextTick(callback, err);
        else throw err;
        return false;
      };
      if (!socket) return fail($ERR_IPC_CHANNEL_CLOSED());
      // The zero-alloc primitive only frames a handle; pure-message frames
      // would need a separate JSON-only write path.
      if (handle == null) return fail($ERR_INVALID_ARG_VALUE("handle", handle, "a handle is required"));
      if (message !== undefined) {
        return fail($ERR_INVALID_ARG_VALUE("message", message, "must be undefined when sending a handle"));
      }
      const ok = socket.sendHandle(handle);
      if (callback) {
        process.nextTick(callback, ok ? null : new Error("sendHandle failed (EAGAIN or channel detached)"));
      }
      return ok;
    },
    ref() {
      socket?.ref();
    },
    unref() {
      socket?.unref();
    },
    close() {
      const s = socket;
      socket = null;
      s?.terminate();
      return Promise.resolve();
    },
  };

  const connectOpts = {
    unix: options.unix,
    socket: {
      data() {},
      drain() {
        options.drain?.();
      },
      close() {
        options.close?.();
      },
      error(_s, err) {
        options.error?.(err);
      },
    },
  };

  const capability = $newPromiseCapability(Promise);
  let settled = false;
  let lastErr;
  let retryTimer;

  const finish = () => {
    settled = true;
    clearTimeout(deadline);
    clearTimeout(retryTimer);
  };

  const deadline = setTimeout(() => {
    if (settled) return;
    finish();
    capability.reject.$call(undefined, new Error(`timed out connecting after ${maxMs}ms (${lastErr?.message ?? lastErr})`));
  }, maxMs);

  const attempt = () => {
    Bun.connect(connectOpts).then(
      sock => {
        if (settled) {
          sock.terminate();
          return;
        }
        finish();
        socket = sock;
        capability.resolve.$call(undefined, channel);
      },
      err => {
        if (settled) return;
        lastErr = err;
        retryTimer = setTimeout(attempt, intervalMs);
      },
    );
  };
  attempt();

  return capability.promise;
}
