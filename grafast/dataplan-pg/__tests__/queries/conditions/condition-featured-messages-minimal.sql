select
  __forums__."id" as "0",
  array(
    select array[null]::text[]
    from app_public.messages as __messages__
    where
      (
        __messages__."forum_id" = __forums__."id"
      ) and (
        __messages__.featured = $1::"bool"
      ) and (
        (__messages__.archived_at is null) = (__forums__."archived_at" is null)
      )
    order by __messages__."id" asc
    limit $2
    offset $3
  )::text as "1",
  array(
    select array[
      (count(*))::text
    ]::text[]
    from app_public.messages as __messages__
    where
      (
        __messages__."forum_id" = __forums__."id"
      ) and (
        __messages__.featured = $4::"bool"
      ) and (
        (__messages__.archived_at is null) = (__forums__."archived_at" is null)
      )
  )::text as "2"
from app_public.forums as __forums__
where
  (
    true /* authorization checks */
  ) and (
    __forums__.archived_at is null
  )
order by __forums__."id" asc;
