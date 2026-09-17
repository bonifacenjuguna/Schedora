// Auto-repost-on-view-threshold: the queue processor for this
// (queue/worker.js's autoRepostWorker) and the queue itself
// (queue/queues.js's autoRepostQueue) already existed and worked - what was
// missing was anything that ever decided WHEN to enqueue a job, and a UI
// for the owner to define that "when." This module is the decision piece:
// called after every view-count poll cycle, it checks every sent post with
// an enabled, not-yet-fired rule and enqueues a repost the moment its
// highest view count (across whichever channels it went to) crosses the
// configured threshold.
//
// This can only ever do anything once the optional GramJS view-tracking
// step (README section 4) is configured - without it, views on `stats`
// never get past NULL, so a threshold simply never has anything to compare
// against. That's an inherent limitation of the feature (Telegram's plain
// Bot API has no view-count endpoint), not a bug in this checker.

const savedItems = require('../db/models/savedItems');
const stats = require('../db/models/stats');
const { scheduleAutoRepost } = require('../queue/queues');

async function checkThresholds() {
  const candidates = await savedItems.findAutoRepostCandidates();
  let triggered = 0;

  for (const item of candidates) {
    const rule = item.options?.autoRepost;
    if (!rule?.targetChannelId || !rule?.viewThreshold) continue; // half-configured - nothing to act on yet

    const views = await stats.maxViewsForItem(item.id);
    if (views >= rule.viewThreshold) {
      await scheduleAutoRepost(item.id, rule.targetChannelId);
      // Marked fired BEFORE the repost actually sends (the worker handles
      // the send itself, async) - same "queued truthfully, not a lie"
      // guarantee the rest of this codebase relies on elsewhere. If the
      // job later fails, the queue's own retry/backoff handles that; this
      // flag only ever needs to prevent re-enqueueing the SAME crossing
      // on every future poll cycle.
      await savedItems.markAutoRepostFired(item.id);
      triggered += 1;
    }
  }

  return triggered;
}

module.exports = { checkThresholds };
