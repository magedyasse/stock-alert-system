<?php

return [
    /*
     | How POST /api/alerts gets an alert into Redis.
     |
     | naive  : insert the row in Postgres, then write Redis inside the same request.
     |          If Redis is down the request fails AFTER the row is committed, so a
     |          client retry creates a second row. This is the T1 failure.
     |
     | outbox : insert the alert and an outbox row in one Postgres transaction and
     |          return 201. A worker copies outbox rows into Redis and retries
     |          until Redis accepts them. This is the T1 fix.
     */
    'mode' => env('ALERT_MODE', 'outbox'),

    /*
     | Redis layout used by the API, the warm-up command, the outbox worker and
     | the engine. Both sides read this value, so they always agree.
     |
     | hash : one Redis Hash per symbol holding every alert of that symbol.
     |        The engine reads the whole hash on every price (T2 failure).
     |
     | zset : one Sorted Set per symbol+direction, score = target price.
     |        The engine only reads the alerts that the price actually crosses.
     */
    'store' => env('ALERT_STORE', 'zset'),

    'prefix' => env('ALERT_KEY_PREFIX', 'alerts'),

    'outbox_transport' => env('OUTBOX_TRANSPORT', 'redis'),

    'stream_driver' => env('STREAM_DRIVER', 'redis'),
];
