import { WebClient } from '@slack/web-api';
import { verifySlackSignature } from '../../lib/verify.js';
import { CANONICAL_URL, EXTERNAL_REF_ID, buildEntity, isDashboardLink } from '../../lib/entity.js';

// One deployment can serve more than one Slack app (e.g. the same app created in two workspaces).
// Each app has its own Signing Secret and Bot Token. Optional env var SLACK_APPS maps the Slack
// App ID (starts with "A", shown in the logs for every event) to that app's credentials:
//   SLACK_APPS={"A0AAAAAAAAA":{"signingSecret":"...","botToken":"xoxb-..."},"A0BBBBBBBBB":{"signingSecret":"...","botToken":"xoxb-..."}}
// Apps not listed there fall back to SLACK_SIGNING_SECRET / SLACK_BOT_TOKEN, so a single-app setup is unchanged.
function credentialsFor(apiAppId) {
  if (process.env.SLACK_APPS) {
    try {
      const apps = JSON.parse(process.env.SLACK_APPS);
      if (apiAppId && apps[apiAppId]) return apps[apiAppId];
    } catch {
      console.error('SLACK_APPS is set but is not valid JSON');
    }
  }
  return { signingSecret: process.env.SLACK_SIGNING_SECRET, botToken: process.env.SLACK_BOT_TOKEN };
}

// SLACK_API_URL is only used by the local test suite (points the client at a mock server).
const clientFor = (botToken) =>
  new WebClient(botToken, process.env.SLACK_API_URL ? { slackApiUrl: process.env.SLACK_API_URL } : {});

async function onLinkShared(slack, event) {
  const entities = (event.links || [])
    .filter((l) => isDashboardLink(l.url))
    .map((l) => buildEntity({ appUnfurlUrl: l.url })); // no preview_url yet: declares embed support only

  if (entities.length === 0) return;

  // channel + ts always work here, even for composer events (see link_shared docs).
  await slack.chat.unfurl({
    channel: event.channel,
    ts: event.message_ts,
    metadata: { entities },
  });
}

async function onEntityDetailsRequested(slack, event) {
  if (event.external_ref?.id !== EXTERNAL_REF_ID) return;

  await slack.entity.presentDetails({
    trigger_id: event.trigger_id,
    metadata: buildEntity({ previewUrl: CANONICAL_URL }), // Slack loads this in the sandboxed iframe
  });
}

export async function POST(request) {
  // Raw body is needed for signature verification, so read it as text first.
  const rawBody = await request.text();

  let payload;
  try {
    payload = JSON.parse(rawBody);
  } catch {
    return new Response('bad request', { status: 400 });
  }

  // The URL-verification handshake only echoes Slack's challenge string back: no data, no side effects.
  // NOTE: this means "Verified" in Slack does NOT prove the Signing Secret in Vercel is right.
  if (payload.type === 'url_verification') {
    return Response.json({ challenge: payload.challenge });
  }

  const event = payload.event || {};
  const { signingSecret, botToken } = credentialsFor(payload.api_app_id);

  // Identifies which Slack app / workspace is calling (no secrets logged).
  console.log('slack event', JSON.stringify({ app: payload.api_app_id, team: payload.team_id, type: event.type }));

  // Every real event must be signed by Slack.
  const valid = verifySlackSignature({
    signingSecret,
    timestamp: request.headers.get('x-slack-request-timestamp'),
    signature: request.headers.get('x-slack-signature'),
    rawBody,
  });
  if (!valid) {
    console.warn('slack signature rejected', JSON.stringify({ app: payload.api_app_id, hasSecret: Boolean(signingSecret) }));
    return new Response('invalid signature', { status: 401 });
  }

  if (payload.type === 'event_callback') {
    try {
      const slack = clientFor(botToken);
      if (event.type === 'link_shared') await onLinkShared(slack, event);
      else if (event.type === 'entity_details_requested') await onEntityDetailsRequested(slack, event);
    } catch (err) {
      // Log and still return 200 so Slack does not retry-storm us.
      console.error(`Slack handler error (${event.type}):`, err?.data || err);
    }
  }

  return new Response('', { status: 200 });
}
