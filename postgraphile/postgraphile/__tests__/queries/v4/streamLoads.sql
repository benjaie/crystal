select
  __person__."id"::text as "0"
from "c"."person" as __person__
order by __person__."id" asc
limit 1;

select * from (select
  __post__."id"::text as "0",
  __post__."headline" as "1",
  __post__."id"::text as "2"
from "a"."post" as __post__
where (
  __post__."author_id" = $1::"int4"
)
order by __post__."id" asc) as page limit $2 offset $3;

with __post_identifiers__ as materialized (
  select ids.ordinality - 1 as idx, (ids.value->>0)::"int4" as "key0", (ids.value->>1)::bool as active from json_array_elements($4::json) with ordinality as ids
)
select __post_result__.*
from __post_identifiers__,
lateral (
  select * from (select
    __post__."id"::text as "0",
    __post__."headline" as "1",
    __post__."id"::text as "2",
    __post_identifiers__.idx as "3"
  from "a"."post" as __post__
  where
    (
      __post__."author_id" = $1::"int4"
    ) and (
      __post_identifiers__.active is true
    ) and (
      __post__."id" > __post_identifiers__."key0"
    )
  order by __post__."id" asc) as page limit $2 offset $3
) as __post_result__;

with __post_identifiers__ as materialized (
  select ids.ordinality - 1 as idx, (ids.value->>0)::"int4" as "key0", (ids.value->>1)::bool as active from json_array_elements($4::json) with ordinality as ids
)
select __post_result__.*
from __post_identifiers__,
lateral (
  select * from (select
    __post__."id"::text as "0",
    __post__."headline" as "1",
    __post__."id"::text as "2",
    __post_identifiers__.idx as "3"
  from "a"."post" as __post__
  where
    (
      __post__."author_id" = $1::"int4"
    ) and (
      __post_identifiers__.active is true
    ) and (
      __post__."id" > __post_identifiers__."key0"
    )
  order by __post__."id" asc) as page limit $2 offset $3
) as __post_result__;

with __post_identifiers__ as materialized (
  select ids.ordinality - 1 as idx, (ids.value->>0)::"int4" as "key0", (ids.value->>1)::bool as active from json_array_elements($4::json) with ordinality as ids
)
select __post_result__.*
from __post_identifiers__,
lateral (
  select * from (select
    __post__."id"::text as "0",
    __post__."headline" as "1",
    __post__."id"::text as "2",
    __post_identifiers__.idx as "3"
  from "a"."post" as __post__
  where
    (
      __post__."author_id" = $1::"int4"
    ) and (
      __post_identifiers__.active is true
    ) and (
      __post__."id" > __post_identifiers__."key0"
    )
  order by __post__."id" asc) as page limit $2 offset $3
) as __post_result__;

with __post_identifiers__ as materialized (
  select ids.ordinality - 1 as idx, (ids.value->>0)::"int4" as "key0", (ids.value->>1)::bool as active from json_array_elements($4::json) with ordinality as ids
)
select __post_result__.*
from __post_identifiers__,
lateral (
  select * from (select
    __post__."id"::text as "0",
    __post__."headline" as "1",
    __post__."id"::text as "2",
    __post_identifiers__.idx as "3"
  from "a"."post" as __post__
  where
    (
      __post__."author_id" = $1::"int4"
    ) and (
      __post_identifiers__.active is true
    ) and (
      __post__."id" > __post_identifiers__."key0"
    )
  order by __post__."id" asc) as page limit $2 offset $3
) as __post_result__;

with __post_identifiers__ as materialized (
  select ids.ordinality - 1 as idx, (ids.value->>0)::"int4" as "key0", (ids.value->>1)::bool as active from json_array_elements($4::json) with ordinality as ids
)
select __post_result__.*
from __post_identifiers__,
lateral (
  select * from (select
    __post__."id"::text as "0",
    __post__."headline" as "1",
    __post__."id"::text as "2",
    __post_identifiers__.idx as "3"
  from "a"."post" as __post__
  where
    (
      __post__."author_id" = $1::"int4"
    ) and (
      __post_identifiers__.active is true
    ) and (
      __post__."id" > __post_identifiers__."key0"
    )
  order by __post__."id" asc) as page limit $2 offset $3
) as __post_result__;

with __post_identifiers__ as materialized (
  select ids.ordinality - 1 as idx, (ids.value->>0)::"int4" as "key0", (ids.value->>1)::bool as active from json_array_elements($4::json) with ordinality as ids
)
select __post_result__.*
from __post_identifiers__,
lateral (
  select * from (select
    __post__."id"::text as "0",
    __post__."headline" as "1",
    __post__."id"::text as "2",
    __post_identifiers__.idx as "3"
  from "a"."post" as __post__
  where
    (
      __post__."author_id" = $1::"int4"
    ) and (
      __post_identifiers__.active is true
    ) and (
      __post__."id" > __post_identifiers__."key0"
    )
  order by __post__."id" asc) as page limit $2 offset $3
) as __post_result__;

with __post_identifiers__ as materialized (
  select ids.ordinality - 1 as idx, (ids.value->>0)::"int4" as "key0", (ids.value->>1)::bool as active from json_array_elements($4::json) with ordinality as ids
)
select __post_result__.*
from __post_identifiers__,
lateral (
  select * from (select
    __post__."id"::text as "0",
    __post__."headline" as "1",
    __post__."id"::text as "2",
    __post_identifiers__.idx as "3"
  from "a"."post" as __post__
  where
    (
      __post__."author_id" = $1::"int4"
    ) and (
      __post_identifiers__.active is true
    ) and (
      __post__."id" > __post_identifiers__."key0"
    )
  order by __post__."id" asc) as page limit $2 offset $3
) as __post_result__;

with __post_identifiers__ as materialized (
  select ids.ordinality - 1 as idx, (ids.value->>0)::"int4" as "key0", (ids.value->>1)::bool as active from json_array_elements($4::json) with ordinality as ids
)
select __post_result__.*
from __post_identifiers__,
lateral (
  select * from (select
    __post__."id"::text as "0",
    __post__."headline" as "1",
    __post__."id"::text as "2",
    __post_identifiers__.idx as "3"
  from "a"."post" as __post__
  where
    (
      __post__."author_id" = $1::"int4"
    ) and (
      __post_identifiers__.active is true
    ) and (
      __post__."id" > __post_identifiers__."key0"
    )
  order by __post__."id" asc) as page limit $2 offset $3
) as __post_result__;

with __post_identifiers__ as materialized (
  select ids.ordinality - 1 as idx, (ids.value->>0)::"int4" as "key0", (ids.value->>1)::bool as active from json_array_elements($4::json) with ordinality as ids
)
select __post_result__.*
from __post_identifiers__,
lateral (
  select * from (select
    __post__."id"::text as "0",
    __post__."headline" as "1",
    __post__."id"::text as "2",
    __post_identifiers__.idx as "3"
  from "a"."post" as __post__
  where
    (
      __post__."author_id" = $1::"int4"
    ) and (
      __post_identifiers__.active is true
    ) and (
      __post__."id" > __post_identifiers__."key0"
    )
  order by __post__."id" asc) as page limit $2 offset $3
) as __post_result__;

with __post_identifiers__ as materialized (
  select ids.ordinality - 1 as idx, (ids.value->>0)::"int4" as "key0", (ids.value->>1)::bool as active from json_array_elements($4::json) with ordinality as ids
)
select __post_result__.*
from __post_identifiers__,
lateral (
  select * from (select
    __post__."id"::text as "0",
    __post__."headline" as "1",
    __post__."id"::text as "2",
    __post_identifiers__.idx as "3"
  from "a"."post" as __post__
  where
    (
      __post__."author_id" = $1::"int4"
    ) and (
      __post_identifiers__.active is true
    ) and (
      __post__."id" > __post_identifiers__."key0"
    )
  order by __post__."id" asc) as page limit $2 offset $3
) as __post_result__;

with __post_identifiers__ as materialized (
  select ids.ordinality - 1 as idx, (ids.value->>0)::"int4" as "key0", (ids.value->>1)::bool as active from json_array_elements($4::json) with ordinality as ids
)
select __post_result__.*
from __post_identifiers__,
lateral (
  select * from (select
    __post__."id"::text as "0",
    __post__."headline" as "1",
    __post__."id"::text as "2",
    __post_identifiers__.idx as "3"
  from "a"."post" as __post__
  where
    (
      __post__."author_id" = $1::"int4"
    ) and (
      __post_identifiers__.active is true
    ) and (
      __post__."id" > __post_identifiers__."key0"
    )
  order by __post__."id" asc) as page limit $2 offset $3
) as __post_result__;