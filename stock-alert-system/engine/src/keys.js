// The one place that knows the Redis key names. The Laravel side
// (app/Services/AlertCache.php) builds the same keys from the same env vars.
export const hashKey = (prefix, symbol) => `${prefix}:hash:${symbol}`;

export const zsetKey = (prefix, symbol, direction) =>
  `${prefix}:zset:${symbol}:${direction}`;
