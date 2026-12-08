{{ config(materialized='table') }}

-- Une ligne par message du programme parti depuis le 13 juillet 2026, SMS ou
-- RCS, avec tous les axes d'analyse. Sert les onglets de detail du dashboard
-- « Le RCS dans le programme v2 ». Perimetre et definitions : ceux de
-- analytics.messages_rcs_sms et fact.messages_envoyes ; videos :
-- fact.messages_videos.
--
-- format_message : « Texte court » = 160 octets ou moins (RCS simple) ; « Texte
--   long » = au-dela, en RCS une carte avec image jusqu'au 3 decembre 2026,
--   parfois sans image depuis.
-- delai_ouverture_minutes : entre l'envoi et la derniere mise a jour du
--   message, pour les RCS ouverts. L'heure de lecture n'est pas enregistree :
--   c'est une approximation, un maximum si la ligne a ete modifiee apres.
-- mois_de_programme : mois ecoules depuis le debut de la cohorte, 1 = premier.
-- telephone : celui de analytics.rcs_parents, vide sous 10 RCS.

with messages as (
    select *
    from {{ ref('messages_rcs_sms') }}
    where date_envoi >= '2026-07-13'
),

textes as (
    select event_id, occurred_at, updated_at, length(body) as nb_caracteres
    from {{ ref('stg_1001mots_app__text_messages') }}
),

-- titre de la video dans l'appli ; il manque pour un contenu sur cinq
titres as (
    select id_contenu::string as contenu_id, max(nullif(trim(titre), '')) as titre
    from {{ source('mots_app', 'bubble_contents') }}
    group by 1
),

videos as (
    select
        messages_videos.message_id,
        coalesce(titres.titre, 'Sans titre (' || messages_videos.contenu_id || ')') as contenu,
        messages_videos.is_video_lancee_7j,
        messages_videos.is_video_vue_moitie_7j,
        messages_videos.is_recul_complet
    from {{ ref('messages_videos') }} as messages_videos
    left join titres
        on titres.contenu_id = messages_videos.contenu_id
),

cohortes as (
    select group_name, max(date_started) as date_debut
    from {{ ref('groups') }}
    group by 1
),

departements as (
    select family_id, max(nullif(trim(departement), '')) as departement
    from {{ ref('mecene') }}
    group by 1
),

parents_1 as (
    select distinct parent1_id as parent_id
    from {{ ref('child') }}
    where parent1_id is not null
)

select
    messages.message_id,
    messages.parent_id,
    messages.family_id,
    messages.cohorte,
    messages.date_envoi,
    messages.mois_envoi,
    messages.is_mois_en_cours,
    messages.jours_depuis_envoi,
    dayofweekiso(messages.date_envoi)                           as jour_rang,
    decode(dayofweekiso(messages.date_envoi), 1, 'Lundi', 2, 'Mardi', 3, 'Mercredi',
           4, 'Jeudi', 5, 'Vendredi', 6, 'Samedi', 7, 'Dimanche') as jour,
    hour(messages.horodatage_envoi)                             as heure,
    messages.canal,
    messages.is_rcs,
    messages.issue,
    iff(messages.is_message_court, 'Texte court', 'Texte long') as format_message,
    coalesce(messages.lien_type, 'Sans lien suivi')             as lien,
    textes.nb_caracteres,
    iff(messages.issue = 'Ouvert',
        greatest(datediff(minute, textes.occurred_at, textes.updated_at), 0), null) as delai_ouverture_minutes,
    case telephones.telephone_rang when 1 then 'Ouvre des RCS' when 2 then 'Lecture inconnue'
                                   when 3 then 'Reçoit en SMS' when 4 then 'Indéterminé' end as telephone,
    telephones.telephone_rang,
    iff(parents_1.parent_id is not null, 'Parent 1', 'Parent 2') as parent_rang,
    coalesce(departements.departement, 'Inconnu')               as departement,
    iff(cohortes.date_debut <= messages.date_envoi,
        floor(datediff(day, cohortes.date_debut, messages.date_envoi) / 30) + 1, null) as mois_de_programme,
    videos.message_id is not null                               as is_message_video,
    videos.contenu,
    coalesce(videos.is_recul_complet, false)                    as is_recul_video_complet,
    coalesce(videos.is_video_lancee_7j, false)                  as is_video_lancee,
    coalesce(videos.is_video_vue_moitie_7j, false)              as is_video_vue_moitie
from messages
inner join textes
    on textes.event_id = messages.message_id
left join videos
    on videos.message_id = messages.message_id
left join cohortes
    on cohortes.group_name = messages.cohorte
left join departements
    on departements.family_id = messages.family_id
left join parents_1
    on parents_1.parent_id = messages.parent_id
left join {{ ref('rcs_parents') }} as telephones
    on telephones.parent_id = messages.parent_id
