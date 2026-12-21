-- 头部足以补满一批；只有头部活跃请求不足半批时才需要查询尾部。
with oldest as materialized (
    select request_id, change_version, oldest_pending_at
    from request_analytics_pending_requests
    order by oldest_pending_at, request_id
    limit $1::bigint
), live_head as materialized (
    select p.* from oldest p
    join lateral (select 1 from model_requests where id = p.request_id limit 1) src on true
    order by p.oldest_pending_at, p.request_id
    limit ($1::bigint / 2)
), recent as materialized (
    select request_id, change_version, oldest_pending_at
    from request_analytics_pending_requests
    where (oldest_pending_at, request_id) > (
        select oldest_pending_at, request_id from oldest
        order by oldest_pending_at desc, request_id desc limit 1
    )
    order by oldest_pending_at desc, request_id desc
    limit $1::bigint
), live as materialized (
    select * from live_head
    union all
    (select p.* from recent p
     join lateral (select 1 from model_requests where id = p.request_id limit 1) src on true
     order by p.oldest_pending_at, p.request_id
     limit ($1::bigint / 2 - (select count(*) from live_head)))
)
select request_id, change_version from live
union all
(select p.request_id, p.change_version from oldest p
 where not exists (select 1 from live_head h where h.request_id = p.request_id)
 order by p.oldest_pending_at, p.request_id
 limit ($1::bigint - (select count(*) from live)))
