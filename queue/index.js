// Queue used for audits, API logs, events, insights and webhooks.
// BULLMQ_ENABLED=true selects BullMQ (Redis); any other value, or none, selects NATS Streaming.
// Services pass both configs to init(); only the selected driver is loaded and connected, so in BullMQ mode
// nothing connects to NATS, and in NATS mode nothing is sent through Redis.
const log4js = require('log4js');

const logLevel = process.env.LOG_LEVEL ? process.env.LOG_LEVEL : 'info';
log4js.configure({
    appenders: { out: { type: 'stdout', layout: { type: 'basic' } } },
    categories: { default: { appenders: ['out'], level: logLevel.toUpperCase() } }
});

const version = require('../package.json').version;
const loggerName = process.env.HOSTNAME ? `[${process.env.DATA_STACK_NAMESPACE}] [${process.env.HOSTNAME}] [data.stack-queue ${version}]` : `[data.stack-queue ${version}]`;
const logger = log4js.getLogger(loggerName);

let driver = null;
let connection = null;

// bullmqConfig: the service's bullmqConfig { redisHost, redisPort, connectTimeout }
// streamingConfig: the service's streamingConfig { url, user, pass, maxReconnectAttempts, ... }
function init(bullmqConfig, streamingConfig) {
    if (driver) {
        logger.warn(`Queue already initialized with ${driver.name}, reusing the connection`);
        return connection;
    }
    const bullmqEnabled = String(process.env.BULLMQ_ENABLED).toLowerCase() === 'true';
    driver = bullmqEnabled ? require('./bullmq') : require('./nats');
    logger.info(`Queue driver: ${driver.name} (BULLMQ_ENABLED=${process.env.BULLMQ_ENABLED || ''})`);
    connection = driver.init(bullmqEnabled ? bullmqConfig : streamingConfig);
    return connection;
}

function selectedDriver() {
    if (!driver) {
        throw new Error('Queue is not initialized. Call init() first.');
    }
    return driver;
}

module.exports = {
    init: init,
    getQueue: (queueName, config) => selectedDriver().getQueue(queueName, config),
    registerWorker: (queueName, processor, config) => selectedDriver().registerWorker(queueName, processor, config),
    shutdown: () => (driver ? driver.shutdown() : Promise.resolve()),
    isReady: () => !!driver && driver.isReady()
};
