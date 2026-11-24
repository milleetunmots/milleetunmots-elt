{{ config(materialized='view') }}

-- Les messages (SMS et RCS) de la table events, sortants comme entrants, avec
-- les colonnes de messagerie que stg_1001mots_app__events ne remonte pas :
-- identifiant de campagne RCS, repli SMS, motif d'echec, fournisseur, lien.
--
-- POURQUOI UN SECOND STAGING SUR events. stg_1001mots_app__events ne garde que
-- la DATE des evenements, or dire qu'un lien a ete ouvert « dans la minute »
-- demande l'heure. Et lui ajouter des colonnes sans pousser serait defait par
-- le run nocturne, qui reconstruit tout depuis la branche principale. D'ou une
-- vue nouvelle : elle relit le brut a chaque requete et ne perime pas.
--
-- Les horodatages sont en heure de Paris (le brut est en UTC).
--
-- spot_hit_status, tel que l'application le pose (Event::SPOT_HIT_STATUS) :
--   0 en attente, 1 livre, 2 envoye, 3 en cours, 4 echec, 5 expire, 6 lu.
-- Le 6 n'existe que pour le RCS. Lecture metier dans fact.messages_envoyes.
--
-- body contient le prenom de l'enfant : il reste ici, aucun modele en aval ne
-- le reprend.

with source as (
    select *
    from {{ source('mots_app', 'events') }}
    where type = 'Events::TextMessage'
      and _sdc_deleted_at is null
)

select
    id::string                                                      as event_id,
    iff(related_type = 'Parent', related_id::string, null)          as parent_id,
    convert_timezone('Europe/Paris', occurred_at)::timestamp_ntz    as occurred_at,
    convert_timezone('Europe/Paris', occurred_at)::date             as date_occurred,
    convert_timezone('Europe/Paris', created_at)::timestamp_ntz     as created_at,
    convert_timezone('Europe/Paris', updated_at)::timestamp_ntz     as updated_at,
    -- heure a laquelle la ligne est arrivee dans l'entrepot : son maximum dit
    -- jusqu'a quand la table est a jour
    convert_timezone('Europe/Paris', _sdc_batched_at)::timestamp_ntz as loaded_at,
    body::string                                                    as body,
    octet_length(body)                                              as body_bytesize,
    originated_by_app::boolean                                      as is_originated_by_app,
    message_provider::string                                        as message_provider,
    spot_hit_status::integer                                        as spot_hit_status,
    spot_hit_message_id::string                                     as spot_hit_message_id,
    spot_hit_rcs_id::string                                         as spot_hit_rcs_id,
    coalesce(is_fallback, false)::boolean                           as is_fallback,
    rcs_error_code::string                                          as rcs_error_code,
    link_sent_substring::string                                     as link_sent_substring,
    -- link_sent_substring vaut « <id du lien>/<2 caracteres de controle> »
    nullif(split_part(link_sent_substring, '/', 1), '')::string     as redirection_url_id,
    coalesce(is_support_module_message, false)::boolean             as is_support_module_message,
    aircall_message_id::string                                      as aircall_message_id,
    workshop_id::string                                             as workshop_id
from source
