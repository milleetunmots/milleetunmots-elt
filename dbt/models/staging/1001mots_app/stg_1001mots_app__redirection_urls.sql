{{ config(materialized='view') }}

-- Un lien suivi par parent, enfant et contenu : c'est son identifiant qui est
-- glisse dans le message (https://app.1001mots.org/r/<id>/<controle>).
-- Vue, pour les memes raisons que stg_1001mots_app__text_messages.

with source as (
    select *
    from {{ source('mots_app', 'redirection_urls') }}
)

select
    id::string                              as redirection_url_id,
    redirection_target_id::string           as redirection_target_id,
    parent_id::string                       as parent_id,
    child_id::string                        as child_id,
    redirection_url_visits_count::integer   as visits_count,
    to_date(
            nullif(created_at::string, '')
    ) as date_created,
    to_date(
            nullif(discarded_at::string, '')
    ) as date_discarded
from source
