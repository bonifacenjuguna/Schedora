const { Queue } = require('bullmq');
const { getQueueConnection } = require('./redisClient');

// removeOnComplete/removeOnFail limits are set deliberately per the memory
// budget concern: unbounded BullMQ job history in Redis is a known slow
// memory-creep cause on a 512MB instance.
const defaultJobOptions = {
  removeOnComplete: { count: 100 },
  removeOnFail: { count: 200 },
  attempts: 5,
  backoff: { type: 'exponential', delay: 5000 },
};

function makeQueue(name) {
  // Dedicated BullMQ connection - never the general-purpose request-path
  // client (see redisClient.js for why this split matters).
  return new Queue(name, { connection: getQueueConnection(), defaultJobOptions });
}

const scheduledPostQueue = makeQueue('scheduled-posts');
const autoDeleteQueue = makeQueue('auto-delete');
const autoRepostQueue = makeQueue('auto-repost');
const statsPollQueue = makeQueue('stats-poll');

async function schedulePost(savedItemId, sendAt, jobIdOverride) {
  const delay = Math.max(0, new Date(sendAt).getTime() - Date.now());
  // v2.2.1 BUG FIX: BullMQ rejects a custom jobId containing exactly one
  // colon (its own validation: a colon-containing id is only accepted if
  // splitting on ':' yields exactly 3 parts - see Job.validateOptions).
  // `post:15` has 2 parts and was ALWAYS being rejected with "Custom Id
  // cannot contain :" - this bug predates this rebuild entirely, it just
  // never got exercised against a real running worker until now (see
  // worker.js's v2.2.0 fix). Switched to hyphens throughout, matching
  // BullMQ's own documented recommendation for job-id separators.
  const jobId = jobIdOverride || `post-${savedItemId}`;
  return scheduledPostQueue.add('send', { savedItemId }, { jobId, delay });
}

async function cancelScheduledPost(savedItemId) {
  const job = await scheduledPostQueue.getJob(`post-${savedItemId}`);
  if (job) await job.remove();
}

async function scheduleAutoDelete(savedItemId, deleteAt, messageRefs, jobIdOverride) {
  const delay = Math.max(0, new Date(deleteAt).getTime() - Date.now());
  // v2.2.1: see schedulePost's comment above - same BullMQ colon-count bug.
  const jobId = jobIdOverride || `autodelete-${savedItemId}`;
  return autoDeleteQueue.add('delete', { savedItemId, messageRefs }, { jobId, delay });
}

async function cancelAutoDelete(savedItemId) {
  const job = await autoDeleteQueue.getJob(`autodelete-${savedItemId}`);
  if (job) await job.remove();
}

// Auto-repost-on-view-threshold: the worker for this queue already existed
// (queue/worker.js's autoRepostWorker), but nothing ever called .add() on
// it - there was no rule-creation UI, so the queue sat wired but silent.
// See services/autoRepost.js for the threshold check that enqueues this,
// and create-post/index.js for where the rule itself gets configured.
async function scheduleAutoRepost(savedItemId, targetChannelId) {
  // jobId includes the target so re-arming a rule (e.g. after editing it
  // and it fires again) toward a *different* channel doesn't collide with
  // a still-in-flight job for the previous target.
  const jobId = `repost-${savedItemId}-${targetChannelId}`;
  return autoRepostQueue.add('repost', { savedItemId, targetChannelId }, { jobId });
}

module.exports = {
  scheduledPostQueue,
  autoDeleteQueue,
  autoRepostQueue,
  statsPollQueue,
  schedulePost,
  cancelScheduledPost,
  scheduleAutoDelete,
  cancelAutoDelete,
  scheduleAutoRepost,
};
