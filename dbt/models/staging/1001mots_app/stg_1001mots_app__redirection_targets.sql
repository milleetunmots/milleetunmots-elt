{{ config(materialized='view') }}

-- Le contenu vers lequel pointe un lien suivi : une video ou un formulaire de
-- la table media. Vue, pour les memes raisons que
-- stg_1001mots_app__text_messages.

with source as (
    select *
    from {{ source('mots_app', 'redirection_targets') }}
)

select
    id::string          as redirection_target_id,
    medium_id::string   as medium_id,
    to_date(
            nullif(created_at::string, '')
    ) as date_created,
    to_date(
            nullif(discarded_at::string, '')
    ) as date_discarded
from source
