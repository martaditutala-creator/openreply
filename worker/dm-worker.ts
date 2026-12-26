import { createDMWorker } from "@/lib/queue/dm-worker";
import { recordWorkerHeartbeat } from "@/lib/ops/worker-health";
import { reconcileComments } from "@/lib/polling/comment-reconciler";
import { attachPendingNextReels } from "@/lib/automation/attach-next-reel";
import { prisma } from "@/lib/db/client";
import { createInstagramContext } from "@/lib/instagram/context";
import { subscribeInstagramAccountToWebhooks } from "@/lib/meta/client";
import os from "node:os";

const worker = createDMWorker();
const startedAt = new Date().toISOString();
const HEARTBEAT_INTERVAL_MS = 30_000;
// Polling safety net for comments that webhooks miss. Runs in the worker because
// it must fire every few minutes and Vercel's free crons only run once a day.
const POLL_INTERVAL_MS = Number(
  process.env.COMMENT_POLL_INTERVAL_MS ?? 5 * 60_000
);

console.log("[DM Worker] Started");

async function heartbeat() {
  try {
    await recordWorkerHeartbeat({
      pid: process.pid,
      hostname: os.hostname(),
      startedAt,
    });
  } catch (error) {
    const message = error instanceof Error ? error.message : "Unknown error";
    console.error("[DM Worker] Heartbeat failed:", message);
  }
}

// Accounts are subscribed to webhook fields only when they connect, so an
// account connected before a field was added never receives it. Renew each
// subscription at boot with the stored token, which needs no new login.
async function renewWebhookSubscriptions() {
  const accounts = await prisma.instagramAccount.findMany({
    where: { provider: "META" },
    select: {
      provider: true,
      metaLogin: true,
      workspaceId: true,
      zernioAccountId: true,
      instagramId: true,
      accessToken: true,
      username: true,
    },
  });
  for (const account of accounts) {
    let failure: string | null = null;
    try {
      const context = await createInstagramContext(account);
      if (context.provider !== "META") continue;
      const result = await subscribeInstagramAccountToWebhooks(
        account.instagramId,
        context
      );
      if (!result.success) failure = "Meta did not confirm the subscription";
    } catch (error) {
      failure = error instanceof Error ? error.message : "Unknown error";
    }
    await prisma.operationalEvent.create({
      data: {
        workspaceId: account.workspaceId,
        source: "WORKER",
        level: failure ? "WARNING" : "INFO",
        message: failure
          ? `Webhook subscription renewal failed for @${account.username}: ${failure}`
          : `Webhook subscription renewed for @${account.username}`,
      },
    });
  }
}

setTimeout(() => {
  renewWebhookSubscriptions().catch((error) => {
    const message = error instanceof Error ? error.message : "Unknown error";
    console.error("[DM Worker] Webhook subscription renewal failed:", message);
  });
}, 5_000);

void heartbeat();
const heartbeatTimer = setInterval(() => void heartbeat(), HEARTBEAT_INTERVAL_MS);

async function poll() {
  try {
    const attached = await attachPendingNextReels();
    if (attached.bound > 0 || attached.failedAccounts > 0) {
      console.log("[DM Worker] Next-reel attachment:", attached);
    }
    await reconcileComments();
  } catch (error) {
    const message = error instanceof Error ? error.message : "Unknown error";
    console.error("[DM Worker] Comment reconciliation failed:", message);
  }
}

// Kick off one sweep shortly after boot, then on a fixed interval.
setTimeout(() => void poll(), 10_000);
const pollTimer = setInterval(() => void poll(), POLL_INTERVAL_MS);

async function shutdown(signal: string) {
  console.log(`[DM Worker] ${signal} received, closing worker`);
  clearInterval(heartbeatTimer);
  clearInterval(pollTimer);
  await worker.close();
  process.exit(0);
}

process.on("SIGINT", () => void shutdown("SIGINT"));
process.on("SIGTERM", () => void shutdown("SIGTERM"));
