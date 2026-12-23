// NATS Streaming driver with the same functions as the BullMQ driver.
// Every queue is the channel "dnio.<queue>" with one durable queue group named after the queue, so a message waits
// in NATS until a consumer acks it. A message is acked after its handler finished. A failed run is retried like a
// BullMQ job: the original data is published again with a backoff delay, up to BULLMQ_JOB_ATTEMPTS runs.
const crypto = require('crypto');
const EventEmitter = require('events');
const stan = require('node-nats-streaming');
let log4js = require('log4js');

let version = require('../package.json').version;
let loggerName = process.env.HOSTNAME ? `[${process.env.DATA_STACK_NAMESPACE}] [${process.env.HOSTNAME}] [data.stack-nats ${version}]` : `[data.stack-nats ${version}]`;
let logger = log4js.getLogger(loggerName);

const CLUSTER_ID = process.env.STREAMING_CHANNEL || 'datastack-cluster';
const CHANNEL_PREFIX = 'dnio.';       // keeps clear of the 3.2.x channels ("events" was used there with another format)
const ACK_WAIT_MS = 120000;           // a message not acked within this time (pod died) is delivered again
const MAX_HOLD_MS = 30000;            // a delayed message is held at most this long, then published again
const RECONNECT_DELAY_MS = 2000;
const SHUTDOWN_WAIT_MS = 4000;        // services give shutdown() 5 s before they exit
const MAX_IN_FLIGHT_ERROR = 'stan: max in flight reached.';

let options = null;
let client = null;
let ready = false;
let closing = false;
let workers = [];
let waiting = [];   // publishes made while not connected, sent on connect
let running = new Set();   // handlers in progress, awaited by shutdown()
// Returned by init(). Each reconnect may create a new NATS client, so services listen here for 'connect' and 'reconnect'
const events = new EventEmitter();

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const channel = (queueName) => CHANNEL_PREFIX + queueName;
const toError = (err) => (err instanceof Error ? err : new Error(String(err)));

// NATS keeps one session per client id, so a restarted pod (or two services sharing a HOSTNAME) must not reuse one
function newClientId() {
    const base = (process.env.HOSTNAME || 'dnio').replace(/[^a-zA-Z0-9_-]/g, '-');
    return `${base}-${crypto.randomBytes(4).toString('hex')}`;
}

function connect() {
    if (closing) return;
    const clientId = newClientId();
    const conn = stan.connect(CLUSTER_ID, clientId, options);
    client = conn;
    conn.on('connect', function () {
        ready = true;
        logger.info(`Connected to NATS Streaming (cluster ${CLUSTER_ID}) as ${clientId}`);
        subscribeMissing();
        sendWaiting();
        events.emit('connect');
    });
    conn.on('disconnect', function () {
        ready = false;
        logger.warn('Disconnected from NATS server');
    });
    conn.on('reconnecting', function () {
        logger.info('Reconnecting to NATS server');
    });
    conn.on('reconnect', function () {
        ready = true;
        logger.info('Reconnected to NATS server');
        subscribeMissing();
        sendWaiting();
        events.emit('reconnect');
    });
    conn.on('connection_lost', function (err) {
        logger.error(`NATS Streaming connection lost: ${err && err.message}`);
    });
    conn.on('error', function (err) {
        logger.error(`NATS Streaming error: ${err && (err.message || err)}`);
    });
    // A lost or failed connection is closed for good: start a new one, which subscribes every worker again
    conn.on('close', function () {
        if (client !== conn) return;
        client = null;
        ready = false;
        if (closing) return;
        logger.warn(`NATS Streaming connection closed, connecting again in ${RECONNECT_DELAY_MS} ms`);
        events.emit('close');
        setTimeout(connect, RECONNECT_DELAY_MS);
    });
}

let init = (config) => {
    logger.debug(`NATS Streaming init: cluster ${CLUSTER_ID}, url ${config && (config.url || config.servers)}`);
    // waitOnFirstConnect: without it a failed first connect closes silently and the 'close' above never fires
    options = Object.assign({}, config, { waitOnFirstConnect: true });
    connect();
    return events;
};

function publish(queueName, envelope, tries = 1) {
    return new Promise((resolve, reject) => {
        if (!ready || !client) {
            waiting.push({ queueName, envelope, resolve, reject });
            return;
        }
        client.publish(channel(queueName), JSON.stringify(envelope), (err) => {
            // The library still sends the message in this case and calls back again with the real result
            if (err && err.message === MAX_IN_FLIGHT_ERROR) return;
            if (!err) return resolve();
            // Not confirmed (connection lost, ack timeout): try again shortly; while reconnecting it waits in the list
            if (closing || tries >= 3) return reject(toError(err));
            setTimeout(() => publish(queueName, envelope, tries + 1).then(resolve, reject), 1000);
        });
    });
}

function sendWaiting() {
    const list = waiting;
    waiting = [];
    if (list.length) logger.info(`Sending ${list.length} messages queued while disconnected`);
    list.forEach((item) => publish(item.queueName, item.envelope).then(item.resolve, item.reject));
}

// Same shape as BullMQ's queue.add(name, data, opts); only opts.delay is used
let getQueue = (queueName) => ({
    add: (jobName, data, opts = {}) => {
        const envelope = { data: data };
        if (opts.delay > 0) envelope.notBefore = Date.now() + opts.delay;
        return publish(queueName, envelope);
    }
});

// Subscribes the workers that have no subscription on the current client (new client, or registered while reconnecting)
function subscribeMissing() {
    workers.filter((worker) => worker.conn !== client).forEach(subscribe);
}

function subscribe(worker) {
    const conn = client;
    worker.conn = conn;
    const opts = conn.subscriptionOptions();
    opts.setDurableName(worker.queueName);
    opts.setDeliverAllAvailable();
    opts.setManualAckMode(true);
    opts.setAckWait(ACK_WAIT_MS);
    opts.setMaxInFlight(worker.concurrency);
    const sub = conn.subscribe(channel(worker.queueName), worker.queueName, opts);
    sub.on('error', (err) => logger.error(`Subscription error (${worker.queueName}): ${err && (err.message || err)}`));
    // No answer to the subscribe request: start over with a new connection, which subscribes every worker again
    sub.on('timeout', () => {
        logger.error(`Subscription to ${worker.queueName} timed out, reconnecting`);
        if (client === conn) conn.close();
    });
    sub.on('message', (msg) => handleMessage(worker, msg).catch((err) => logger.error(`Message handling failed on ${worker.queueName}: ${err.message}`)));
    logger.trace(`Worker started (${worker.queueName}) concurrency=${worker.concurrency}`);
}

function ack(msg) {
    try {
        msg.ack();
    } catch (err) {
        // The connection it came on is gone: NATS delivers the message again
        logger.debug(`Ack failed for message ${msg.getSequence()}: ${err.message}`);
    }
}

async function handleMessage(worker, msg) {
    const raw = msg.getData();
    let envelope;
    try {
        envelope = JSON.parse(raw);
    } catch (err) {
        envelope = null;
    }
    if (!envelope || typeof envelope !== 'object' || !('data' in envelope)) {
        logger.error(`Dropping message ${msg.getSequence()} on ${worker.queueName}: not a queue message`);
        return ack(msg);
    }
    const wait = (envelope.notBefore || 0) - Date.now();
    if (wait > MAX_HOLD_MS) {
        // Holding it until due could pass the ack wait: hold part of it, then put it back on the queue
        await sleep(MAX_HOLD_MS);
        if (closing) return;
        return publish(worker.queueName, envelope).then(() => ack(msg),
            (err) => logger.error(`Could not put delayed message back on ${worker.queueName}: ${err.message}`));
    }
    if (wait > 0) await sleep(wait);
    // Shutting down: leave it unacked, NATS delivers it to another pod
    if (closing) return;
    const run = runHandler(worker, msg, raw, envelope);
    running.add(run);
    try {
        await run;
    } finally {
        running.delete(run);
    }
}

async function runHandler(worker, msg, raw, envelope) {
    const attempt = envelope.attempt || 1;
    try {
        // A fresh copy: handlers change their payload, and a retry must start from the original
        await worker.processor(JSON.parse(raw).data);
    } catch (err) {
        const attempts = parseInt(process.env.BULLMQ_JOB_ATTEMPTS) || 3;
        logger.error(`Error processing message ${msg.getSequence()} on ${worker.queueName} (attempt ${attempt} of ${attempts}): ${err.message}`);
        if (attempt < attempts) {
            // Same backoff as the BullMQ jobs: 2 s, 4 s, 8 s ...
            const retry = { data: envelope.data, attempt: attempt + 1, notBefore: Date.now() + 2000 * Math.pow(2, attempt - 1) };
            try {
                await publish(worker.queueName, retry);
            } catch (publishErr) {
                // Not acked, so NATS delivers it again after the ack wait
                return logger.error(`Could not queue retry on ${worker.queueName}: ${publishErr.message}`);
            }
        }
    }
    ack(msg);
}

function registerWorker(queueName, processor, config = {}) {
    const { concurrency } = config;
    const worker = {
        queueName: queueName,
        processor: processor,
        concurrency: parseInt(concurrency) || parseInt(process.env.BULLMQ_WORKER_CONCURRENCY) || 1
    };
    workers.push(worker);
    if (ready) subscribe(worker);
    return worker;
}

// Waits for running handlers so they can ack, like BullMQ's worker.close().
// close() keeps the durable queue groups, so messages sent while this service is down wait for it.
async function shutdown() {
    closing = true;
    if (running.size) {
        logger.info(`Waiting for ${running.size} running handlers`);
        await Promise.race([Promise.allSettled([...running]), sleep(SHUTDOWN_WAIT_MS)]);
    }
    if (waiting.length) logger.warn(`Shutting down with ${waiting.length} messages not sent to NATS`);
    logger.info('Shutting down NATS Streaming...');
    return new Promise((resolve) => {
        if (!client) return resolve();
        const timer = setTimeout(resolve, 5000);
        client.once('close', () => {
            clearTimeout(timer);
            logger.info('NATS Streaming shutdown complete');
            resolve();
        });
        client.close();
    });
}

function isReady() {
    return ready;
}

module.exports = {
    name: 'NATS',
    init: init,
    getQueue: getQueue,
    registerWorker: registerWorker,
    shutdown: shutdown,
    isReady: isReady
};
