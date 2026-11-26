"use strict";

const { loginAsync } = require("@dongdev/fca-unofficial");

const state = {
  ctx: null,
  api: null,
  mqtt: null,
  userID: null,
  connected: false,
  enabled: false,
  message: "",
  delay: 5,
  groups: [],
  selectedGroups: new Set(),
  pausedThreads: new Set(),
  targetUserID: "",
  privateUserIDs: [],
  pausedPrivateUsers: new Set(),
  privateThreadMap: new Map(),
  receivedCount: 0,
  sentCount: 0,
  activity: [],
  timers: new Map(),
  processedMessages: new Set(),
  sending: Promise.resolve()
};

function logActivity(message) {
  state.activity.push({
    message: String(message).slice(0, 300),
    time: new Date().toISOString()
  });

  if (state.activity.length > 100) {
    state.activity.splice(0, state.activity.length - 100);
  }
}

function safeError(error) {
  let message = "تعذر تنفيذ العملية";

  if (typeof error === "string") {
    message = error;
  } else if (error && typeof error === "object") {
    message =
      error.message ||
      error.error?.message ||
      error.error ||
      error.reason ||
      error.code ||
      error.type ||
      (() => {
        try {
          return JSON.stringify(error);
        } catch {
          return "تعذر قراءة تفاصيل الخطأ";
        }
      })();
  }

  return String(message).slice(0, 300);
}

function clearPendingReplies() {
  for (const pending of state.timers.values()) {
    clearTimeout(pending.timer || pending);
  }

  state.timers.clear();
}

function enqueueSend(text, threadID, privateOwner = '') {
  state.sending = state.sending.catch(() => {}).then(async () => {
    const id = String(threadID);

    if (!state.api || !state.connected) {
      throw new Error("الحساب غير متصل");
    }

    const selected = state.selectedGroups.has(id);
    const owner = String(privateOwner || state.privateThreadMap.get(id) || "");
    const privateTarget = Boolean(owner && state.privateUserIDs.includes(owner));

    if (!state.enabled || state.pausedThreads.has(id) ||
        (privateTarget && state.pausedPrivateUsers.has(owner)) ||
        (!selected && !privateTarget)) {
      return;
    }

    const completeText = String(text);
    if (!completeText.trim()) {
      throw new Error("الرسالة فارغة");
    }

    await state.api.sendMessage(completeText, String(threadID));
    state.sentCount++;
  });

  return state.sending;
}

function waitForMqttReady(mqtt, timeoutMs = 45000) {
  return new Promise((resolve, reject) => {
    let settled = false;

    const cleanup = () => {
      clearTimeout(timer);
      mqtt.removeListener("ready", onReady);
      mqtt.removeListener("error", onError);
      mqtt.removeListener("stop_listen", onStop);
    };

    const finish = (error) => {
      if (settled) return;
      settled = true;
      cleanup();

      if (error) reject(error);
      else resolve();
    };

    const onReady = () => finish();

    const onError = error => {
      // توافق مع المكتبة التي تمرر أحداث الحالة عبر وسيط error.
      if (error && typeof error === "object" && error.type === "ready" && error.error == null) {
        finish();
        return;
      }

      if (error && typeof error === "object" && error.type === "stop_listen") {
        finish(new Error(
          "توقف مستمع Messenger: " + safeError(error.error || error)
        ));
        return;
      }

      finish(new Error(
        "خطأ في اتصال MQTT: " + safeError(error)
      ));
    };

    const onStop = event => {
      finish(new Error(
        "توقف مستمع Messenger: " + safeError(event && event.error ? event.error : event)
      ));
    };

    const timer = setTimeout(() => {
      finish(new Error(
        "انتهت مهلة انتظار جاهزية MQTT (45 ثانية)"
      ));
    }, timeoutMs);

    mqtt.on("ready", onReady);
    mqtt.on("error", onError);
    mqtt.on("stop_listen", onStop);
  });
}

async function connect(credentials) {
  if (state.connected) {
    throw new Error("الحساب متصل بالفعل");
  }

  if (!credentials || typeof credentials !== "object") {
    throw new Error("بيانات الربط غير صالحة");
  }

  const ctx = await loginAsync(credentials, {
    listenEvents: true,
    selfListen: false,
    emitReady: true
  });

  if (!ctx || !ctx.api) {
    throw new Error("لم تُنشأ جلسة Messenger");
  }

  state.ctx = ctx;
  state.api = ctx.api;
  state.userID = String(ctx.userID || "");
  state.connected = true;

  try {
    const threads = await state.api.getThreadList(100, null, ["INBOX"]);

    state.groups = (Array.isArray(threads) ? threads : [])
      .filter(thread => thread && thread.threadID)
      .map(thread => ({
        id: String(thread.threadID),
        name: String(thread.name || thread.threadID),
        isGroup: Boolean(thread.isGroup),
        participantIDs: Array.isArray(thread.participantIDs)
          ? thread.participantIDs.map(String)
          : [],
        type: thread.isGroup ? "group" : "private"
      }));

    logActivity("تم الاتصال وتحميل المحادثات الخاصة والجماعية.");
    return state.groups;
  } catch (error) {
    logActivity(
      "تم الاتصال، لكن تعذر تحميل القروبات: " + safeError(error)
    );
    throw error;
  }
}

function attachListener() {
  if (!state.api) {
    throw new Error("الحساب غير متصل");
  }

  if (state.mqtt) {
    return state.mqtt;
  }

  const mqtt = state.api.listenMqtt();

  if (!mqtt || typeof mqtt.on !== "function") {
    throw new Error("تعذر إنشاء مستمع رسائل Messenger");
  }

  state.mqtt = mqtt;

  const handleMessage = event => {
    if (!event || !["message", "message_reply"].includes(event.type)) return;
    if (!state.enabled || !state.connected) return;
    if (!event.threadID || !event.senderID || !event.messageID) return;
    if (String(event.senderID) === state.userID) return;

    const threadID = String(event.threadID);
    const messageID = String(event.messageID);

    const senderID = String(event.senderID);

    // لا نسمح باعتبار أي قروب محادثة خاصة لمجرد تطابق ID المرسل.
    const knownThread = state.groups.find(group => group.id === threadID);
    const isKnownPrivateThread = Boolean(
      knownThread && knownThread.isGroup === false
    );

    // الخاص فقط: يجب أن يطابق معرّف المحادثة ID الشخص نفسه.
    // لا يكفي تطابق senderID لأن الشخص قد يكتب داخل قروب.
    const privateOwner = state.privateUserIDs.find(id =>
      id === threadID &&
      (!knownThread || knownThread.isGroup === false)
    ) || "";

    if (privateOwner) {
      state.privateThreadMap.set(threadID, privateOwner);
    }

    const selected = state.selectedGroups.has(threadID);
    const privateTarget = Boolean(privateOwner);

    if (!selected && !privateTarget) {
      if (typeof event.body === "string" && event.body.trim()) {
        logActivity(
          "رسالة واردة لم يتم ربطها بشخص مراقَب: senderID=" +
          senderID + " | threadID=" + threadID
        );
      }
      return;
    }

    if (state.pausedThreads.has(threadID)) return;
    if (privateOwner && state.pausedPrivateUsers.has(privateOwner)) return;
    if (typeof event.body !== "string" || !event.body.trim()) return;

    // منع تكرار الرسالة إذا أصدرتها المكتبة بأكثر من نوع حدث.
    if (state.processedMessages.has(messageID)) return;

    state.processedMessages.add(messageID);
    state.receivedCount++;

    if (state.processedMessages.size > 2000) {
      const oldest = state.processedMessages.values().next().value;
      state.processedMessages.delete(oldest);
    }

    // مؤقت مستقل لكل رسالة، وليس لكل قروب.
    const timer = setTimeout(async () => {
      state.timers.delete(messageID);

      if (!state.enabled || !state.connected) return;
      if (state.pausedThreads.has(threadID)) return;

      const currentPrivateOwner = state.privateThreadMap.get(threadID) || "";
      const stillSelected = state.selectedGroups.has(threadID);
      const stillTarget = currentPrivateOwner &&
        state.privateUserIDs.includes(currentPrivateOwner);

      if (stillTarget && state.pausedPrivateUsers.has(currentPrivateOwner)) return;
      if (!stillSelected && !stillTarget) return;

      try {
        await enqueueSend(state.message, threadID, currentPrivateOwner);
        logActivity("تم إرسال رد كامل في المحادثة: " + threadID);
      } catch (error) {
        logActivity("تعذر إرسال الرد: " + safeError(error));
      }
    }, state.delay * 1000);

    state.timers.set(messageID, { timer, threadID, senderID, privateOwner });
  };

  mqtt.on("message", handleMessage);
  mqtt.on("message_reply", handleMessage);

  mqtt.on("error", error => {
    // حدث ready يصل من بعض إصدارات المكتبة داخل حدث error.
    if (error && typeof error === "object" && error.type === "ready" && error.error == null) {
      return;
    }

    if (error && typeof error === "object" && error.type === "stop_listen") {
      logActivity("توقف مستمع الرسائل: " + safeError(error.error || error));
      return;
    }

    logActivity("خطأ في اتصال الرسائل اللحظية: " + safeError(error));
  });

  mqtt.on("stop_listen", event => {
    logActivity("توقف مستمع الرسائل: " + safeError(event));
  });

  return mqtt;
}

async function sendStartupNoticeToPrivateUsers(userIDs) {
  const notice = "تم البدء بنجاح، QUASAR يعمل الآن.";

  for (const rawID of userIDs) {
    const userID = String(rawID);

    if (state.pausedPrivateUsers.has(userID)) {
      logActivity("تم تخطي إشعار البدء لشخص متوقف: " + userID);
      continue;
    }

    try {
      await state.api.sendMessage(notice, userID);
      logActivity("تم إرسال إشعار بدء التشغيل مباشرةً إلى: " + userID);
    } catch (error) {
      logActivity(
        "تعذر إرسال إشعار البدء مباشرةً إلى " +
        userID + ": " + safeError(error)
      );
    }
  }
}

async function start(options = {}) {
  if (!state.connected || !state.api) {
    throw new Error("اربط الحساب أولاً");
  }

  const message = options.message;
  const delay = Number(options.delay);
  const selectedGroups = options.selectedGroups;
  const suppliedIDs = Array.isArray(options.privateUserIDs)
    ? options.privateUserIDs
    : (options.targetUserID ? [options.targetUserID] : []);

  const privateUserIDs = [...new Set(
    suppliedIDs.map(id => String(id || "").trim()).filter(Boolean)
  )];

  if (typeof message !== "string" || !message.trim()) {
    throw new Error("اكتب رسالة رد صحيحة");
  }

  if (!Number.isInteger(delay) || delay < 5 || delay > 3600) {
    throw new Error("التأخير يجب أن يكون من 5 إلى 3600 ثانية");
  }

  if (!Array.isArray(selectedGroups)) {
    throw new Error("قائمة المحادثات غير صالحة");
  }

  if (privateUserIDs.length > 4 ||
      privateUserIDs.some(id => !/^\d{5,30}$/.test(id))) {
    throw new Error("أدخل أربعة IDs صحيحة كحد أقصى");
  }

  const available = new Set(state.groups.map(group => group.id));
  const chosen = [...new Set(selectedGroups.map(String))];

  if (chosen.some(id => !available.has(id))) {
    throw new Error("توجد محادثات غير صالحة في الاختيار");
  }

  if (chosen.length === 0 && privateUserIDs.length === 0) {
    throw new Error("اختر محادثة أو أدخل ID شخص واحد على الأقل");
  }

  // تحديث مباشر للنص والتأخير والاختيارات أثناء التشغيل.
  state.message = message;
  state.delay = delay;
  state.selectedGroups = new Set(chosen);
  state.privateUserIDs = privateUserIDs;
  state.targetUserID = privateUserIDs[0] || "";

  for (const id of [...state.pausedPrivateUsers]) {
    if (!privateUserIDs.includes(id)) state.pausedPrivateUsers.delete(id);
  }

  if (state.enabled) {
    logActivity("تم تحديث نص الرد والتأخير والمحادثات أثناء التشغيل.");
    return status();
  }

  try {
    const mqtt = attachListener();

    logActivity("جاري انتظار جاهزية اتصال MQTT...");
    await waitForMqttReady(mqtt);

    logActivity("اتصال MQTT جاهز.");
    state.enabled = true;
    logActivity("تم تشغيل الرد التلقائي للمحادثات المختارة.");

    // إشعار البدء يُرسل للخاص المحدد فقط، ولا يُرسل إلى المجموعات.
    await sendStartupNoticeToPrivateUsers(state.privateUserIDs);

    return status();
  } catch (error) {
    state.enabled = false;
    clearPendingReplies();

    if (state.mqtt && state.api && state.api.stopListeningAsync) {
      try {
        await state.api.stopListeningAsync();
      } catch (_) {}
    }

    state.mqtt = null;
    throw error;
  }
}

function stop() {
  state.enabled = false;
  clearPendingReplies();

  logActivity("تم إيقاف الرد التلقائي وإلغاء الردود المؤجلة.");
}

function setThreadPaused(threadID, paused) {
  const id = String(threadID || "").trim();

  if (!id) {
    throw new Error("معرّف المحادثة غير صالح");
  }

  if (paused) {
    state.pausedThreads.add(id);

    // إلغاء الردود المؤجلة لهذه المحادثة فقط.
    for (const [messageID, pending] of state.timers.entries()) {
      if (String(pending.threadID) === id) {
        clearTimeout(pending.timer);
        state.timers.delete(messageID);
      }
    }

    logActivity("تم إيقاف الرد في المحادثة: " + id);
  } else {
    state.pausedThreads.delete(id);
    logActivity("تم استئناف الرد في المحادثة: " + id);
  }

  return status();
}

function setPrivateUserPaused(userID, paused) {
  const id = String(userID || "").trim();

  if (!state.privateUserIDs.includes(id)) {
    throw new Error("هذا الشخص غير موجود في قائمة المراقبة");
  }

  if (paused) {
    state.pausedPrivateUsers.add(id);

    for (const [messageID, pending] of state.timers.entries()) {
      if (String(pending.privateOwner || "") === id ||
          String(pending.senderID || "") === id ||
          String(pending.threadID) === id ||
          state.privateThreadMap.get(String(pending.threadID)) === id) {
        clearTimeout(pending.timer);
        state.timers.delete(messageID);
      }
    }

    logActivity("تم إيقاف مراقبة الشخص: " + id);
  } else {
    state.pausedPrivateUsers.delete(id);
    logActivity("تم استئناف مراقبة الشخص: " + id);
  }

  return status();
}

function setAllPrivatePaused(paused) {
  for (const id of state.privateUserIDs) {
    if (paused) state.pausedPrivateUsers.add(id);
    else state.pausedPrivateUsers.delete(id);
  }

  if (paused) {
    for (const [messageID, pending] of state.timers.entries()) {
      if (pending.privateOwner &&
          state.privateUserIDs.includes(pending.privateOwner)) {
        clearTimeout(pending.timer);
        state.timers.delete(messageID);
      }
    }
  }

  logActivity(paused ? "تم إيقاف جميع الأشخاص." : "تم استئناف جميع الأشخاص.");
  return status();
}

async function disconnect() {
  stop();

  if (state.mqtt && state.api && state.api.stopListeningAsync) {
    try {
      await state.api.stopListeningAsync();
    } catch (error) {
      logActivity("تعذر إيقاف مستمع MQTT: " + safeError(error));
    }
  }

  state.mqtt = null;
  state.api = null;
  state.ctx = null;
  state.userID = null;
  state.connected = false;
  state.groups = [];
  state.selectedGroups.clear();
  state.pausedThreads.clear();
  state.targetUserID = "";
  state.privateUserIDs = [];
  state.pausedPrivateUsers.clear();
  state.privateThreadMap.clear();
  state.processedMessages.clear();

  logActivity("تم فصل الحساب.");
}

function status() {
  return {
    connected: state.connected,
    enabled: state.enabled,
    message: state.message,
    delay: state.delay,
    groups: state.groups,
    selectedGroups: [...state.selectedGroups],
    pausedThreads: [...state.pausedThreads],
    targetUserID: state.targetUserID,
    privateUserIDs: [...state.privateUserIDs],
    pausedPrivateUsers: [...state.pausedPrivateUsers],
    receivedCount: state.receivedCount,
    sentCount: state.sentCount,
    activity: state.activity.slice(-30).reverse()
  };
}

module.exports = {
  connect,
  start,
  stop,
  setThreadPaused,
  setPrivateUserPaused,
  setAllPrivatePaused,
  disconnect,
  status
};
