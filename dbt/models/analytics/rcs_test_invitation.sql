{{ config(materialized='view') }}

-- Le seul tirage au sort entre RCS et SMS : l'invitation a prendre rendez-vous
-- avant chaque appel. Une ligne par famille tiree et par session d'appel
-- terminee, demarree apres le tirage, a statut renseigne : le bras, et ce qui
-- a suivi (rendez-vous pris, appel OK). Sert la carte « Invitation au
-- rendez-vous » du dashboard « Le RCS dans le programme ».
--
-- LE TIRAGE (application, AssignCalendlyInvitationChannelService, depuis le 25
-- juin 2026). Au premier envoi d'invitation, chaque famille recoit pour de bon
-- une etiquette ab_testing_calendly_invite_rcs ou _sms. Le bras RCS recoit
-- l'invitation en carte RCS (image et bouton), le bras SMS le meme texte en
-- SMS. Controle du 2026-11-10 : toutes les invitations du bras RCS sont parties
-- en RCS, toutes celles du bras SMS en SMS.
--
-- LES BRAS NE FONT PAS TOUT A FAIT LA MEME TAILLE. Le tirage se fait par
-- accompagnante et par envoi, en coupant chaque paquet en deux : quand le
-- paquet est impair, la famille en trop va au RCS, et une famille seule va
-- toujours au RCS. D'ou la colonne strate (jour du tirage x accompagnante x
-- cohorte x session) : la lecture juste compare les deux bras a l'interieur
-- de chaque strate qui contient les deux. Les taux bruts par bras en sont tres
-- proches, et c'est eux que la carte affiche.
--
-- CE QUE CA VAUT (lecture du 2026-11-10, 2 230 sessions RCS et 1 973 SMS dans
-- 372 strates, intervalles a 95 % par reechantillonnage des familles) :
--   rendez-vous pris  45,0 % en RCS, 46,0 % en SMS ; ecart dans les strates
--                     -0,6 point [-3,8 ; +2,7]
--   appels OK         65,9 % et 64,4 % ; ecart +1,6 point [-1,5 ; +4,6]
--   equilibre         appel precedent OK : -0,7 point [-2,8 ; +1,5]
-- Aucun ecart ne se distingue de zero : la carte RCS ne fait ni plus ni moins
-- prendre rendez-vous que le SMS, a 3 ou 4 points pres.
--
-- Une famille portant les deux etiquettes est ecartee (aucune a ce jour).

with etiquettes as (
    select
        taggings.taggable_id                                    as family_id,
        max(iff(tags.tag_name = 'ab_testing_calendly_invite_rcs', 1, 0)) as is_bras_rcs,
        max(iff(tags.tag_name = 'ab_testing_calendly_invite_sms', 1, 0)) as is_bras_sms,
        min(taggings.date_created)                              as date_tirage
    from {{ ref('stg_1001mots_app__taggings') }} as taggings
    inner join {{ ref('stg_1001mots_app__tags') }} as tags
        on tags.tag_id = taggings.tag_id
    where taggings.taggable_type = 'ChildSupport'
      and tags.tag_name in ('ab_testing_calendly_invite_rcs', 'ab_testing_calendly_invite_sms')
    group by 1
),

bras as (
    select
        family_id,
        iff(is_bras_rcs = 1, 'RCS', 'SMS')                      as bras,
        date_tirage
    from etiquettes
    where is_bras_rcs + is_bras_sms = 1
),

accompagnantes as (
    select family_id, cohort_name, max(supporter_name) as supporter_name
    from {{ ref('super_table') }}
    group by 1, 2
),

sessions as (
    select * from {{ ref('rcs_familles_sessions') }}
)

select
    sessions.family_id,
    sessions.cohorte,
    sessions.session,
    sessions.date_debut_session,
    bras.bras,
    bras.date_tirage,
    md5(concat_ws('|', bras.date_tirage::string,
                  coalesce(accompagnantes.supporter_name, ''),
                  sessions.cohorte, sessions.session::string)) as strate,
    sessions.is_rdv_pris,
    sessions.is_appel_ok
from sessions
inner join bras
    on bras.family_id = sessions.family_id
left join accompagnantes
    on accompagnantes.family_id = sessions.family_id
    and accompagnantes.cohort_name = sessions.cohorte
where sessions.date_debut_session >= bras.date_tirage
