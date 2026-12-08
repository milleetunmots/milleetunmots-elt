{{ config(materialized='table') }}

-- Une ligne par message du programme dont le lien mene a une video de l'appli
-- video, avec ce que la famille en a fait dans les 7 jours : appli ouverte sur
-- ce contenu, video lancee, video vue a moitie. C'est la mesure d'interet a
-- utiliser pour comparer SMS et RCS -- pas les ouvertures de lien de
-- fact.messages_envoyes, qui comptent les apercus charges par la messagerie.
--
-- LE RATTACHEMENT. Une session de l'appli compte pour un message quand elle
-- porte la meme famille et le meme contenu, et qu'elle a ete creee entre le
-- jour d'envoi et 7 jours apres. Meme regle pour un SMS et pour un RCS : la
-- carte RCS, son SMS de repli et le SMS d'avant menent au meme contenu.
-- Limites :
--   - c'est la FAMILLE qui est reconnue, pas le parent : si les deux parents
--     recoivent le message et qu'un seul regarde, les deux messages comptent ;
--   - un contenu renvoye a la meme famille a moins de 7 jours d'ecart fait
--     compter la meme session deux fois ;
--   - les sessions sont importees chaque nuit : les messages des 7 derniers
--     jours n'ont pas encore tout leur recul (is_recul_complet).
--
-- « Video lancee » (video_percentage > 0) demande un geste du parent ; « appli
-- ouverte » peut encore venir d'un apercu qui execute la page. Preferer la
-- video lancee.
--
-- PERIMETRE : messages Spot-Hit deja partis, rattaches a une famille, dont le
-- lien pointe un contenu de l'appli video (adresse en nom=rec…). Les videos
-- YouTube et les formulaires n'y sont pas : rien ne dit s'ils ont ete vus.
-- Les cohortes exclues des analyses restent visibles (is_cohorte_exclue).

with messages as (
    select *
    from {{ ref('messages_envoyes') }}
    where fournisseur = 'spot_hit'
      and issue <> 'Programmé'
      and is_avec_lien
      and family_id is not null
),

cibles as (
    select * from {{ ref('stg_1001mots_app__redirection_targets') }}
),

media as (
    select * from {{ ref('stg_1001mots_app__media') }}
),

sessions as (
    select
        family_id,
        video_app_content_id,
        date_created,
        max(coalesce(video_percentage, 0)) as video_percentage
    from {{ ref('stg_1001mots_app__bubble_sessions') }}
    where family_id is not null
      and video_app_content_id is not null
    group by 1, 2, 3
),

messages_video as (
    select
        messages.*,
        media.video_app_content_id
    from messages
    inner join cibles
        on cibles.redirection_target_id = messages.redirection_target_id
    inner join media
        on media.medium_id = cibles.medium_id
    where media.video_app_content_id is not null
),

suites as (
    select
        messages_video.message_id,
        max(sessions.video_percentage)      as video_percentage_max
    from messages_video
    inner join sessions
        on sessions.family_id = messages_video.family_id
        and sessions.video_app_content_id = messages_video.video_app_content_id
        and sessions.date_created >= messages_video.date_envoi
        and sessions.date_created <= dateadd(day, 7, messages_video.date_envoi)
    group by 1
)

select
    messages_video.message_id,
    messages_video.parent_id,
    messages_video.family_id,
    messages_video.cohort_name,
    messages_video.is_cohorte_exclue,
    messages_video.date_envoi,
    messages_video.canal,
    messages_video.is_rcs,
    messages_video.is_message_court,
    messages_video.issue,
    messages_video.video_app_content_id                         as contenu_id,
    messages_video.lien_cible                                   as contenu,
    suites.message_id is not null                               as is_appli_ouverte_7j,
    coalesce(suites.video_percentage_max, 0) > 0                as is_video_lancee_7j,
    coalesce(suites.video_percentage_max, 0) >= 50              as is_video_vue_moitie_7j,
    datediff(day, messages_video.date_envoi,
             convert_timezone('Europe/Paris', current_timestamp())::date) > 7 as is_recul_complet
from messages_video
left join suites
    on suites.message_id = messages_video.message_id
