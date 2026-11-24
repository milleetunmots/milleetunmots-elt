{{ config(materialized='view') }}

-- Une ligne par ouverture d'un lien suivi. Aucune information sur l'appareil
-- ni le navigateur : une ouverture automatique (apercu du lien par
-- l'application de messagerie) ne se distingue d'un clic que par son delai.
-- Horodatage en heure de Paris (le brut est en UTC).
-- Vue, pour les memes raisons que stg_1001mots_app__text_messages.

with source as (
    select *
    from {{ source('mots_app', 'redirection_url_visits') }}
)

select
    id::string                                                      as redirection_url_visit_id,
    redirection_url_id::string                                      as redirection_url_id,
    convert_timezone('Europe/Paris', occurred_at)::timestamp_ntz    as occurred_at,
    convert_timezone('Europe/Paris', occurred_at)::date             as date_occurred
from source
