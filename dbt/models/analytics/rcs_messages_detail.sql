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

-- NOMMER UNE VIDEO. Le titre de l'appli video ne suffit pas : il manque pour
-- un contenu sur dix (absent de bubble_contents, ce sont surtout les videos
-- d'ouverture de module), et la meme activite existe en plusieurs videos, une
-- par tranche d'age (trois « Lecture animee »). Trois colonnes la designent :
--   contenu        : titre de l'appli, « Sans titre » s'il manque ;
--   contenu_module : le lot de messages qui porte le lien, nom nettoye
--                    (« ModuleJeu1-semaine1/5 » -> « Jeu 1, semaine 1 ») ; le
--                    message ne garde pas son lot, on le retrouve par la video ;
--                    si elle sert dans plusieurs lots, on garde un lot actif
--                    nomme « Module… » ;
--   contenu_age    : tranche de l'age median des enfants a l'envoi, tous
--                    messages confondus. Deduite, pas lue : l'age cible du
--                    module n'est pas dans les donnees.
-- Ensemble, elles distinguent toutes les videos envoyees au moins 200 fois en
-- RCS (2026-12-29). Grouper par contenu_id, pas par ces libelles.
titres as (
    select id_contenu::string as contenu_id, max(nullif(trim(titre), '')) as titre
    from {{ source('mots_app', 'bubble_contents') }}
    group by 1
),

lots as (
    select videos.video_app_content_id as contenu_id, lots.name as lot
    from {{ ref('stg_1001mots_app__media') }} as videos
    inner join {{ ref('stg_1001mots_app__media') }} as lots
        on lots.type = 'Media::TextMessagesBundle'
        and videos.medium_id in (lots.link1_id, lots.link2_id, lots.link3_id)
    where videos.video_app_content_id is not null
    qualify row_number() over (
        partition by videos.video_app_content_id
        order by lots.date_discarded is null desc, lots.name ilike 'Module%' desc,
                 lots.date_created desc, lots.name) = 1
),

enfants as (
    select family_id, max(date_birth) as date_naissance
    from {{ ref('stg_1001mots_app__children') }}
    group by 1
),

ages as (
    select
        messages_videos.contenu_id,
        median(datediff(month, enfants.date_naissance, messages_videos.date_envoi)) as age_median
    from {{ ref('messages_videos') }} as messages_videos
    inner join enfants
        on enfants.family_id = messages_videos.family_id
    group by 1
),

videos as (
    select
        messages_videos.message_id,
        messages_videos.contenu_id,
        coalesce(titres.titre, 'Sans titre') as contenu,
        -- « ModuleChanson1-semaine2/5 », « ModuleSorties-semaine5 12-17 » :
        -- retire le prefixe, la tranche d'age et le « /5 », espace les mots
        trim(regexp_replace(
            regexp_replace(
                regexp_replace(regexp_replace(regexp_replace(
                    lots.lot, '^Module', ''), '[ -]?[0-9]{2}-[0-9]{2}$', ''), '/[0-9]+$', ''),
                '([a-zé])([A-Z0-9])', '\\1 \\2'),
            '[- ]?semaine ?', ', semaine '))      as contenu_module,
        case
            when ages.age_median < 12 then '0-11 mois'
            when ages.age_median < 18 then '12-17 mois'
            when ages.age_median < 24 then '18-23 mois'
            when ages.age_median < 30 then '24-29 mois'
            when ages.age_median < 36 then '30-35 mois'
            when ages.age_median >= 36 then '36 mois et +'
        end                                       as contenu_age,
        messages_videos.is_appli_ouverte_7j,
        messages_videos.is_video_lancee_7j,
        messages_videos.is_video_vue_moitie_7j,
        messages_videos.is_recul_complet
    from {{ ref('messages_videos') }} as messages_videos
    left join titres
        on titres.contenu_id = messages_videos.contenu_id
    left join lots
        on lots.contenu_id = messages_videos.contenu_id
    left join ages
        on ages.contenu_id = messages_videos.contenu_id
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
    videos.contenu_id,
    videos.contenu,
    videos.contenu_module,
    videos.contenu_age,
    coalesce(videos.is_recul_complet, false)                    as is_recul_video_complet,
    -- le lien a ete suivi jusqu'a l'appli video (session creee dans les 7 jours) :
    -- c'est le compte de clics fiable. Les visites du lien ne le sont pas, la
    -- messagerie charge l'apercu toute seule (303 SMS sur 1 000 visites dans les
    -- 2 minutes). Controle du 2026-12-29 : en SMS, visites tardives (117 pour
    -- 1 000) et pages ouvertes (114) coincident.
    coalesce(videos.is_appli_ouverte_7j, false)                 as is_page_video_ouverte,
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
