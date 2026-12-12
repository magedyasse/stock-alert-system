-- Seed the same shape the system is designed for: 100,000 alerts spread over
-- the 5,000 symbols the simulator publishes (SIM0000 ... SIM4999).
--
--   psql -h localhost -U postgres -d alerts -f scripts/seed-load-test.sql
--   php artisan alerts:warmup
--
-- Targets sit between 100 and 110 so a price walking up from 100 crosses a few
-- of them per symbol and leaves the rest waiting.
insert into alerts (user_id, symbol, target_price, direction, status)
select (random() * 5000000)::bigint,
       'SIM' || lpad((g % 5000)::text, 4, '0'),
       100 + (g / 5000) * 0.5,
       'above',
       'active'
from generate_series(0, 99999) as g;
