{{ config(materialized='table') }}

-- Le RCS convertit-il mieux que le SMS ? Une ligne par demande faite a un
-- parent, avec le canal et si le geste demande a suivi. Sert le dashboard « Le
-- RCS dans le programme v2 ». Un geste est un acte du parent enregistre par
-- l'application, jamais un clic (voir fact.messages_envoyes). Les videos
-- lancees se lisent dans rcs_comparaisons.
--
-- TROIS GESTES :
--   Rendez-vous    famille x session du tirage au sort (rcs_test_invitation),
--                  sessions demarrees avant le 4 decembre 2026 : ensuite tout
--                  part en RCS. SEULE COMPARAISON TIREE AU SORT.
--   Questionnaire  questionnaire initial (lien /fi/) rempli par le parent dans
--                  les 72 heures. Lu dans versions, pas dans
--                  formulaires_reponses : celle-ci part de fact.sms, qui perd
--                  la plupart des RCS (13 familles sur 51 au 8 decembre 2026).
--   Thème          theme du prochain livre choisi le jour de la demande ou le
--                  lendemain, avant la premiere relance.
-- Les deux derniers sont un AVANT / APRES : SMS depuis le 1er septembre 2026,
-- RCS depuis le 3 decembre (textes sans image). La saison et les familles
-- changent aussi.
--
-- LE TELEPHONE (Rendez-vous seulement) est celui des parents invites, deduit
-- des RCS HORS MESSAGES DE RENDEZ-VOUS, 3 au moins, pour ne pas dependre du
-- bras tire. Avec RCS des qu'un parent invite l'accepte.
-- Lecture du 2026-12-08, intervalles a 95 % par reechantillonnage des familles :
--   avec RCS   47,3 % en SMS, 48,1 % en RCS : +0,8 point [-2,3 ; +4,0]
--   sans RCS   45,7 % en SMS, 35,1 % en RCS : -10,6 points [-18,4 ; -2,6]
-- Les deux groupes sont equilibres entre les bras. Meme resultat avec 10 RCS au
-- lieu de 3 (-10,4 [-19,1 ; -1,0]). Sous-groupe regarde apres coup : indice
-- serieux, pas preuve. Les echecs declares (35 % sur ces telephones, 3 % sur les
-- autres) exagerent : l'accuse du SMS de remplacement se perd souvent. La
-- lecture a partir des invitations envoyees, celle du dashboard, est dans
-- rcs_comparaisons.
--
-- Une demande sans tout son recul (is_recul_complet faux) ne compte pas encore.

with messages as (
    select
        messages_rcs_sms.message_id,
        messages_rcs_sms.parent_id,
        messages_rcs_sms.family_id,
        messages_rcs_sms.date_envoi,
        messages_rcs_sms.horodatage_envoi,
        messages_rcs_sms.canal,
        messages_rcs_sms.is_accuses_exploitables,
        messages_rcs_sms.issue,
        messages_rcs_sms.is_repli_sms,
        textes.body ilike '%calendly%'                      as is_message_rdv,
        textes.body ilike '%calendly.com/d%'                as is_invitation_rdv,
        textes.body ilike '%app.1001mots.org/fi/%'          as is_questionnaire,
        textes.body ilike '%app.1001mots.org/s/%'
            and textes.body ilike '%sur le lien pour choisir%' as is_demande_theme
    from {{ ref('messages_rcs_sms') }} as messages_rcs_sms
    inner join {{ ref('stg_1001mots_app__text_messages') }} as textes
        on textes.event_id = messages_rcs_sms.message_id
    where messages_rcs_sms.date_envoi >= '2026-07-01'
),

chargement as (
    select max(loaded_at) as dernier_chargement
    from {{ ref('stg_1001mots_app__text_messages') }}
),

-- Rendez-vous ---------------------------------------------------------------

telephones as (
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

telephones_familles as (
    select invites.family_id, min(telephones.rang) as rang
    from (select distinct family_id, parent_id from messages where is_invitation_rdv) as invites
    inner join telephones
        on telephones.parent_id = invites.parent_id
    group by 1
),

rendez_vous as (
    select
        'Rendez-vous'                                       as geste,
        test.family_id,
        test.date_debut_session                             as date_demande,
        test.bras                                           as canal,
        case telephones_familles.rang when 1 then 'Avec RCS' when 2 then 'Sans RCS' else 'Inconnu' end as telephone,
        test.is_rdv_pris                                    as is_converti,
        true                                                as is_recul_complet
    from {{ ref('rcs_test_invitation') }} as test
    left join telephones_familles
        on telephones_familles.family_id = test.family_id
    where test.date_debut_session < '2026-12-04'
),

-- Questionnaire -------------------------------------------------------------

questionnaires as (
    select family_id, horodatage_envoi, date_envoi, canal
    from messages
    where is_questionnaire
      and date_envoi >= '2026-09-01'
      and family_id is not null
    qualify row_number() over (partition by family_id order by horodatage_envoi, message_id) = 1
),

questionnaires_remplis as (
    select
        item_id::string                                                 as family_id,
        convert_timezone('Europe/Paris', created_at)::timestamp_ntz     as horodatage
    from {{ source('mots_app', 'versions') }}
    where item_type = 'ChildSupport'
      and whodunnit is null
      and created_at >= '2026-08-31'
      and (object_changes::string ilike '%"enrollment_reasons"%'
           or object_changes::string ilike '%"is_bilingual"%'
           or object_changes::string ilike '%"second_language"%')
),

questionnaire as (
    select
        'Questionnaire'                                     as geste,
        questionnaires.family_id,
        questionnaires.date_envoi                           as date_demande,
        questionnaires.canal,
        null                                                as telephone,
        count(questionnaires_remplis.horodatage) > 0        as is_converti,
        dateadd(hour, 72, questionnaires.horodatage_envoi) <= max(chargement.dernier_chargement) as is_recul_complet
    from questionnaires
    cross join chargement
    left join questionnaires_remplis
        on questionnaires_remplis.family_id = questionnaires.family_id
        and questionnaires_remplis.horodatage >= dateadd(hour, -1, questionnaires.horodatage_envoi)
        and questionnaires_remplis.horodatage < dateadd(hour, 72, questionnaires.horodatage_envoi)
    group by questionnaires.family_id, questionnaires.date_envoi, questionnaires.canal, questionnaires.horodatage_envoi
),

-- Theme ---------------------------------------------------------------------

demandes_theme as (
    select parent_id, date_envoi, max(family_id) as family_id, max(canal) as canal
    from messages
    where is_demande_theme
      and date_envoi >= '2026-09-01'
    group by 1, 2
),

choix as (
    select parent_id::string as parent_id, created_at::date as date_ouverture, choice_date::date as date_choix
    from {{ source('mots_app', 'children_support_modules') }}
    where _sdc_deleted_at is null
      and created_at >= '2026-08-01'
),

-- la jointure ecarte les envois dont le choix n'est pas enregistre au nom du
-- parent (quelques petits envois, aucun choix lisible)
theme as (
    select
        'Thème'                                             as geste,
        demandes_theme.family_id,
        demandes_theme.date_envoi                           as date_demande,
        demandes_theme.canal,
        null                                                as telephone,
        count_if(choix.date_choix between demandes_theme.date_envoi
                 and dateadd(day, 1, demandes_theme.date_envoi)) > 0 as is_converti,
        dateadd(day, 2, demandes_theme.date_envoi) <= max(chargement.dernier_chargement) as is_recul_complet
    from demandes_theme
    cross join chargement
    inner join choix
        on choix.parent_id = demandes_theme.parent_id
        and choix.date_ouverture between dateadd(day, -15, demandes_theme.date_envoi)
                                     and dateadd(day, 3, demandes_theme.date_envoi)
    group by demandes_theme.parent_id, demandes_theme.family_id, demandes_theme.date_envoi, demandes_theme.canal
)

select * from rendez_vous
union all
select * from questionnaire
union all
select * from theme
