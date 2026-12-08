{{ config(materialized='table') }}

-- Ce que les parents repondent aux messages du programme, mois par mois,
-- depuis janvier 2025 : reponses ecrites et demandes d'arret (STOP), face au
-- nombre de messages partis. Une ligne par mois, mois en cours compris
-- (is_mois_en_cours).
--
-- Une reponse est un message entrant de la table events. Elle porte
-- l'identifiant de la campagne RCS quand le parent a repondu dans le fil RCS
-- (nb_reponses_rcs) -- historise depuis juillet 2026 seulement.
--
-- LE STOP NE PASSE QUE PAR LE SMS. Les cartes RCS de l'application desactivent
-- le bouton de desinscription : un STOP est un SMS « STOP » recu par Spot-Hit,
-- que l'application enregistre mot pour mot avant d'arreter les envois.
-- Aucun STOP n'a ete ecrit dans un fil RCS a ce jour.
--
-- Les numerateurs sont exposes bruts : tout taux se calcule en ratio de
-- sommes, jamais en moyenne de taux.

with envoyes as (
    select
        mois_envoi                  as mois,
        max(is_mois_en_cours)       as is_mois_en_cours,
        count(*)                    as nb_messages_envoyes,
        count_if(is_rcs)            as nb_rcs_envoyes,
        count(distinct parent_id)   as nb_parents_destinataires
    from {{ ref('messages_rcs_sms') }}
    group by 1
),

reponses as (
    select
        date_trunc('month', date_occurred)::date            as mois,
        count(*)                                            as nb_reponses,
        count_if(spot_hit_rcs_id is not null)               as nb_reponses_rcs,
        count_if(upper(trim(body)) = 'STOP')                as nb_stop,
        count(distinct parent_id)                           as nb_parents_repondants
    from {{ ref('stg_1001mots_app__text_messages') }}
    where not is_originated_by_app
      and date_occurred >= '2025-01-01'
    group by 1
)

select
    envoyes.mois,
    envoyes.is_mois_en_cours,
    envoyes.nb_messages_envoyes,
    envoyes.nb_rcs_envoyes,
    envoyes.nb_parents_destinataires,
    coalesce(reponses.nb_reponses, 0)                       as nb_reponses,
    coalesce(reponses.nb_reponses_rcs, 0)                   as nb_reponses_rcs,
    coalesce(reponses.nb_stop, 0)                           as nb_stop,
    coalesce(reponses.nb_reponses, 0) - coalesce(reponses.nb_stop, 0) as nb_reponses_hors_stop,
    coalesce(reponses.nb_parents_repondants, 0)             as nb_parents_repondants
from envoyes
left join reponses
    on reponses.mois = envoyes.mois
