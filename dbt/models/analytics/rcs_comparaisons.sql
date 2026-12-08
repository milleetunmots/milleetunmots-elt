{{ config(materialized='table') }}

-- SMS contre RCS a perimetre egal, facon test A/B : une ligne par comparaison,
-- avec les deux taux, l'ecart, son intervalle a 95 % et un verdict. Sert
-- l'onglet « A · SMS contre RCS » du dashboard « Le RCS dans le programme v2 ».
--
-- UNE TABLE, parce que la requete prend plus d'une minute. Elle ne perime pas :
-- toutes ses comparaisons sont closes (dernier envoi compte : 30 novembre 2026).
-- Celles de decembre, en cours, se lisent en direct dans rcs_conversions.
--
-- DEUX NIVEAUX DE PREUVE (colonne methode) :
--   Tirage au sort   le test sur l'invitation au rendez-vous, du 1er juillet au
--                    30 novembre 2026. Base : les invitations ENVOYEES, quoi
--                    qu'il arrive ensuite. 100 % des invitations sont parties
--                    par le canal tire ; une seule invitation par session. Le
--                    critere principal est « dans les 7 jours, toutes les
--                    familles » ; les autres lignes le detaillent.
--   Avant / après    le meme message, par SMS puis par RCS. La periode et les
--                    familles changent.
-- Le telephone est deduit des RCS hors messages de rendez-vous, 3 au moins, comme
-- dans rcs_conversions, donc sans dependre du bras. « Sans RCS » est un sous-groupe regarde apres coup : indice serieux.
--
-- LES VIDEOS : chaque message video compare a lui-meme, 90 jours avant et 90
-- jours apres son premier RCS (30 envois au moins de chaque cote), ramene au
-- mix des envois RCS. « Avec image » = texte long, devenu carte ; « texte seul »
-- = texte court, seul le canal change. Lecture du 2026-12-08, tous formats :
-- x 0,95 [0,85 ; 1,07], et x 1,04 [0,92 ; 1,18] une fois corrige de la tendance
-- des videos restees en SMS aux memes dates. La hausse lue d'une annee sur
-- l'autre (rcs_videos_contenus, x 1,5 a x 2) NE TIENT PAS : ces videos etaient
-- deja en hausse (x 1,34) de janvier a mi-mars 2026, avant tout RCS, et 2025
-- etait une annee basse pour elles (x 0,69 contre 2024).
--
-- L'INTERVALLE : variance robuste par grappe (famille ; message video pour les
-- videos). Verdict : un canal fait mieux quand l'intervalle exclut zero ; sinon
-- « Pas d'écart net » quand la marge d'erreur tient dans 25 % du taux
-- SMS, « Pas assez de données » au-dela.
--
-- ECARTES : les reponses et les STOP (un STOP ecrit dans un fil RCS n'etait pas
-- enregistre avant le 3 decembre 2026), les echecs declares (l'accuse du SMS de
-- remplacement se perd).

with definitions as (
    select column1 as rang, column2 as code, column3 as geste, column4 as perimetre, column5 as methode
    from values
        (1,  'rdv_7j',          'Rendez-vous pris dans les 7 jours',    'Toutes les familles',                'Tirage au sort'),
        (2,  'rdv_7j_premiere', 'Rendez-vous pris dans les 7 jours',    'Première invitation seulement',      'Tirage au sort'),
        (3,  'rdv_7j_avec',     'Rendez-vous pris dans les 7 jours',    'Téléphones avec RCS',                'Tirage au sort'),
        (4,  'rdv_7j_sans',     'Rendez-vous pris dans les 7 jours',    'Téléphones sans RCS',                'Tirage au sort'),
        (5,  'rdv_24h',         'Rendez-vous pris dans les 24 heures',  'Toutes les familles',                'Tirage au sort'),
        (6,  'rdv_maintenu',    'Rendez-vous pris et non annulé',       'Toutes les familles',                'Tirage au sort'),
        (7,  'appel_ok',        'Appel OK',                             'Toutes les familles',                'Tirage au sort'),
        (8,  'video_image',     'Vidéo lancée dans les 7 jours',        'RCS avec image',                     'Avant / après'),
        (9,  'video_texte',     'Vidéo lancée dans les 7 jours',        'RCS texte seul',                     'Avant / après'),
        (10, 'theme_relance',   'Thème choisi après la dernière relance', 'RCS texte seul',                   'Avant / après')
),

messages as (
    select
        messages_rcs_sms.parent_id,
        messages_rcs_sms.family_id,
        messages_rcs_sms.date_envoi,
        messages_rcs_sms.horodatage_envoi,
        messages_rcs_sms.canal,
        messages_rcs_sms.issue,
        messages_rcs_sms.is_repli_sms,
        messages_rcs_sms.is_accuses_exploitables,
        textes.body ilike '%calendly%'                      as is_message_rdv,
        textes.body ilike '%calendly.com/d%'
            and textes.body not ilike '%annuler votre%'
            and textes.body not ilike '%appellera vers%'    as is_invitation,
        textes.body ilike '%dernière chance%'               as is_derniere_relance
    from {{ ref('messages_rcs_sms') }} as messages_rcs_sms
    inner join {{ ref('stg_1001mots_app__text_messages') }} as textes
        on textes.event_id = messages_rcs_sms.message_id
    where messages_rcs_sms.date_envoi >= '2026-04-01'
),

-- Le test tire au sort --------------------------------------------------------

etiquettes as (
    select
        taggings.taggable_id                                as family_id,
        max(iff(tags.tag_name = 'ab_testing_calendly_invite_rcs', 'RCS', 'SMS')) as canal,
        min(taggings.date_created)                          as date_tirage
    from {{ ref('stg_1001mots_app__taggings') }} as taggings
    inner join {{ ref('stg_1001mots_app__tags') }} as tags
        on tags.tag_id = taggings.tag_id
    where taggings.taggable_type = 'ChildSupport'
      and tags.tag_name in ('ab_testing_calendly_invite_rcs', 'ab_testing_calendly_invite_sms')
    group by 1
    having count(distinct tags.tag_name) = 1
),

-- les deux parents invites le meme jour font une seule invitation
invitations as (
    select
        messages.family_id,
        etiquettes.canal,
        messages.date_envoi,
        min(messages.horodatage_envoi)                      as horodatage_envoi,
        row_number() over (partition by messages.family_id order by messages.date_envoi) as numero
    from messages
    inner join etiquettes
        on etiquettes.family_id = messages.family_id
    where messages.is_invitation
      and messages.date_envoi between '2026-07-01' and '2026-11-30'
      and messages.date_envoi >= etiquettes.date_tirage
    group by 1, 2, 3
),

rendez_vous as (
    select
        child_support_id::string                                        as family_id,
        convert_timezone('Europe/Paris', created_at)::timestamp_ntz     as horodatage_prise,
        canceled_at is not null                                         as is_annule
    from {{ source('mots_app', 'scheduled_calls') }}
),

telephones_parents as (
    select
        parent_id,
        case
            when count_if(issue in ('Ouvert', 'Reçu')) > 0 then 1
            when count_if(is_repli_sms) > 0 then 2
            else 3
        end                                                 as rang
    from messages
    where is_accuses_exploitables
      and not is_message_rdv
    group by 1
    having count(*) >= 3
),

telephones as (
    select invites.family_id, decode(min(telephones_parents.rang), 1, 'Avec RCS', 2, 'Sans RCS') as telephone
    from (select distinct family_id, parent_id from messages where is_invitation) as invites
    inner join telephones_parents
        on telephones_parents.parent_id = invites.parent_id
    group by 1
),

invitations_suivies as (
    select
        invitations.family_id,
        invitations.canal,
        invitations.numero,
        max(telephones.telephone)                           as telephone,
        max(iff(rendez_vous.horodatage_prise < dateadd(day, 1, invitations.horodatage_envoi), 1, 0)) as rdv_24h,
        max(iff(rendez_vous.family_id is not null, 1, 0))   as rdv_7j,
        max(iff(not rendez_vous.is_annule, 1, 0))           as rdv_maintenu
    from invitations
    left join telephones
        on telephones.family_id = invitations.family_id
    left join rendez_vous
        on rendez_vous.family_id = invitations.family_id
        and rendez_vous.horodatage_prise >= invitations.horodatage_envoi
        and rendez_vous.horodatage_prise < dateadd(day, 7, invitations.horodatage_envoi)
    group by 1, 2, 3
),

-- La derniere relance du theme, SMS jusqu'en juin, RCS depuis juillet ---------

relances as (
    select parent_id, date_envoi, max(family_id) as family_id, max(canal) as canal
    from messages
    where is_derniere_relance
      and date_envoi <= '2026-11-30'
      and canal = iff(date_envoi < '2026-07-01', 'SMS', 'RCS')
    group by 1, 2
),

choix as (
    select parent_id::string as parent_id, created_at::date as date_ouverture, choice_date::date as date_choix
    from {{ source('mots_app', 'children_support_modules') }}
    where _sdc_deleted_at is null
      and created_at >= '2026-02-15'
),

relances_suivies as (
    select
        relances.family_id,
        relances.canal,
        max(iff(choix.date_choix between relances.date_envoi and dateadd(day, 1, relances.date_envoi), 1, 0)) as is_choisi
    from relances
    inner join choix
        on choix.parent_id = relances.parent_id
        and choix.date_ouverture between dateadd(day, -15, relances.date_envoi)
                                     and dateadd(day, 3, relances.date_envoi)
    group by relances.family_id, relances.canal, relances.parent_id, relances.date_envoi
),

observations as (
    select 'rdv_7j' as code, family_id, canal, rdv_7j as y from invitations_suivies
    union all select 'rdv_7j_premiere', family_id, canal, rdv_7j from invitations_suivies where numero = 1
    union all select 'rdv_7j_avec', family_id, canal, rdv_7j from invitations_suivies where telephone = 'Avec RCS'
    union all select 'rdv_7j_sans', family_id, canal, rdv_7j from invitations_suivies where telephone = 'Sans RCS'
    union all select 'rdv_24h', family_id, canal, rdv_24h from invitations_suivies
    union all select 'rdv_maintenu', family_id, canal, rdv_maintenu from invitations_suivies
    union all select 'appel_ok', family_id, bras, is_appel_ok::integer
              from {{ ref('rcs_test_invitation') }} where date_debut_session < '2026-12-04'
    union all select 'theme_relance', family_id, canal, is_choisi from relances_suivies
),

familles as (
    select code, canal, family_id, sum(y) as s, count(y) as n
    from observations
    group by 1, 2, 3
),

taux as (
    select code, canal, sum(s) / sum(n) as p, sum(n) as nb
    from familles
    group by 1, 2
),

variances as (
    select
        taux.code,
        taux.canal,
        max(taux.p)                                         as p,
        max(taux.nb)                                        as nb,
        sum(square(familles.s - taux.p * familles.n)) / square(max(taux.nb))
            * count(*) / nullif(count(*) - 1, 0)            as variance
    from taux
    inner join familles
        on familles.code = taux.code
        and familles.canal = taux.canal
    group by 1, 2
),

gestes as (
    select
        code,
        max(iff(canal = 'SMS', nb, null))                   as nb_sms,
        max(iff(canal = 'RCS', nb, null))                   as nb_rcs,
        max(iff(canal = 'SMS', p, null))                    as taux_sms,
        max(iff(canal = 'RCS', p, null))                    as taux_rcs,
        sqrt(sum(variance))                                 as erreur
    from variances
    group by 1
),

-- Les videos, chaque message compare a lui-meme --------------------------------

videos as (
    select
        contenu_id,
        is_message_court,
        date_envoi,
        is_rcs,
        is_video_lancee_7j::integer                         as y,
        min(iff(is_rcs, date_envoi, null)) over (partition by contenu_id, is_message_court) as date_passage
    from {{ ref('messages_videos') }}
    where not is_cohorte_exclue
      and is_recul_complet
),

contenus as (
    select
        iff(is_message_court, 'video_texte', 'video_image') as code,
        contenu_id,
        count_if(not is_rcs)                                as n_sms,
        count_if(is_rcs)                                    as n_rcs,
        sum(iff(is_rcs, y, 0))                              as s_rcs,
        sum(iff(is_rcs, 0, y)) / nullif(count_if(not is_rcs), 0) * count_if(is_rcs) as s_attendu
    from videos
    where date_passage < '2026-12-01'
      and ((not is_rcs and date_envoi between dateadd(day, -90, date_passage) and dateadd(day, -1, date_passage))
           or (is_rcs and date_envoi between date_passage and dateadd(day, 90, date_passage)))
    group by 1, 2
    having n_sms >= 30 and n_rcs >= 30
),

ecarts_videos as (
    select code, sum(s_rcs - s_attendu) / sum(n_rcs) as d
    from contenus
    group by 1
),

videos_comparees as (
    select
        contenus.code,
        sum(contenus.n_sms)                                 as nb_sms,
        sum(contenus.n_rcs)                                 as nb_rcs,
        sum(contenus.s_attendu) / sum(contenus.n_rcs)       as taux_sms,
        sum(contenus.s_rcs) / sum(contenus.n_rcs)           as taux_rcs,
        sqrt(sum(square(contenus.s_rcs - contenus.s_attendu - ecarts_videos.d * contenus.n_rcs))
             * count(*) / nullif(count(*) - 1, 0)) / sum(contenus.n_rcs) as erreur
    from contenus
    inner join ecarts_videos
        on ecarts_videos.code = contenus.code
    group by 1
),

resultats as (
    select * from gestes
    union all
    select * from videos_comparees
)

select
    definitions.rang,
    definitions.code,
    definitions.geste,
    definitions.perimetre,
    definitions.methode,
    resultats.nb_sms,
    resultats.nb_rcs,
    resultats.taux_sms,
    resultats.taux_rcs,
    resultats.taux_rcs - resultats.taux_sms                         as ecart,
    resultats.taux_rcs - resultats.taux_sms - 1.96 * resultats.erreur as ecart_bas,
    resultats.taux_rcs - resultats.taux_sms + 1.96 * resultats.erreur as ecart_haut,
    case
        when ecart_bas > 0 then 'Le RCS fait mieux'
        when ecart_haut < 0 then 'Le SMS fait mieux'
        when 1.96 * resultats.erreur > 0.25 * resultats.taux_sms then 'Pas assez de données'
        else 'Pas d''écart net'
    end                                                             as verdict
from definitions
inner join resultats
    on resultats.code = definitions.code
