# Safa Radar + Safa Tracker

Telegram bots for Egyptian store price comparison and tracking.
One Cloudflare Worker (`safaqatk-radar`) serves both bots; bot tokens live
in a separate never-redeployed proxy Worker. See COMPARISON.md for the
function-by-function benchmark and STORES.md for the store registry.

Live health: https://safaqatk-radar.safa-radar.workers.dev/health
