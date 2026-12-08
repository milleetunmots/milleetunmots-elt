{{ config(materialized='table') }}

-- La source des cartes du dashboard « Le RCS dans le programme » : une ligne
-- par message du programme deja parti, SMS ou RCS, depuis janvier 2025.
-- Definitions, limites de la mesure et regle de rattachement a la cohorte :
-- fact.messages_envoyes. Ici, seulement le perimetre, les axes de temps et la
-- taille de l'envoi.
--
-- PERIMETRE. Messages envoyes par Spot-Hit (ceux du programme ; les SMS que
-- les accompagnantes envoient par Aircall n'y sont pas), heure d'envoi passee,
-- hors cohortes exclues des analyses.
--
-- « Aujourd'hui » est le jour a Paris : la session Snowflake est a l'heure de
-- Los Angeles, current_date y retarde de neuf heures.
--
-- is_accuses_exploitables : RCS parti a partir du 13 juillet 2026, date depuis
-- laquelle Spot-Hit renvoie livraison, lecture, repli et echec de facon
-- stable. Tout taux sur ce que devient un RCS filtre dessus.
--
-- LA TAILLE DE L'ENVOI (nb_messages_meme_minute, taille_envoi) est le nombre
-- de messages Spot-Hit, SMS et RCS, partant a la meme minute -- cohortes
-- exclues comprises, elles chargent le systeme comme les autres. C'est elle
-- qui explique les « Sans accusé » : l'accuse de livraison se perd dans les
-- grosses salves (limite 2 de fact.messages_envoyes). Trois tranches, posees
-- la ou la part de « Sans accusé » change de palier : 1 a 5 (0 %), 6 a 2 000
-- (25 %), plus de 2 000 (46 %).
--
-- PAS DE COLONNE DE CLIC, et c'est voulu : une ouverture de lien n'est pas un
-- clic (voir fact.messages_envoyes). is_lien_ouvert ne sert ici que de preuve
-- qu'un message est arrive.

with messages as (
    select
        *,
        convert_timezone('Europe/Paris', current_timestamp())::date as aujourd_hui,
        count(*) over (
            partition by date_trunc('minute', horodatage_envoi)
        )                                                           as nb_messages_meme_minute
    from {{ ref('messages_envoyes') }}
    where fournisseur = 'spot_hit'
      and issue <> 'Programmé'
      and date_envoi >= '2025-01-01'
)

select
    message_id,
    parent_id,
    family_id,
    cohort_name                                                 as cohorte,

    date_envoi,
    horodatage_envoi,
    date_trunc('week', date_envoi)::date                        as semaine_envoi,
    date_trunc('month', date_envoi)::date                       as mois_envoi,
    date_trunc('week', date_envoi) = date_trunc('week', aujourd_hui)   as is_semaine_en_cours,
    date_trunc('month', date_envoi) = date_trunc('month', aujourd_hui) as is_mois_en_cours,
    datediff(day, date_envoi, aujourd_hui)                      as jours_depuis_envoi,
    -- 0 = semaine (mois) en cours, 1 = la derniere complete, etc.
    datediff(week, date_envoi, aujourd_hui)                     as semaines_depuis_envoi,
    datediff(month, date_envoi, aujourd_hui)                    as mois_depuis_envoi,

    canal,
    case
        when is_rcs and is_repli_sms then 'RCS remis en SMS'
        when is_rcs then 'RCS'
        else 'SMS'
    end                                                         as canal_detail,
    is_rcs,
    is_repli_sms,
    is_rcs and date_envoi >= '2026-07-13'                       as is_accuses_exploitables,

    issue,
    statut_application,
    motif_echec,
    motif_echec_code,

    is_envoi_programme,
    nb_messages_meme_minute,
    case
        when nb_messages_meme_minute <= 5 then '1 à 5 messages'
        when nb_messages_meme_minute <= 2000 then '6 à 2 000'
        else 'Plus de 2 000'
    end                                                         as taille_envoi,
    case
        when nb_messages_meme_minute <= 5 then 1
        when nb_messages_meme_minute <= 2000 then 2
        else 3
    end                                                         as taille_envoi_rang,

    is_message_court,
    is_avec_lien,
    lien_type,
    is_lien_ouvert
from messages
where not is_cohorte_exclue
