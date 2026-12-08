{{ config(materialized='table') }}

-- Une ligne par message envoye par l'application a un parent, SMS ou RCS :
-- par quel canal il est parti et ce qu'il est devenu. Messages a venir compris
-- (issue « Programmé »).
--
-- QUI PART EN RCS. Le canal depend du MESSAGE, pas de la famille (regle de
-- l'application, ProgramMessageService) : un message avec image part en carte
-- RCS, un message sans image de 160 octets ou moins en RCS simple, le reste en
-- SMS. Toutes les cohortes recoivent donc les deux, et comparer les familles
-- « RCS » aux familles « SMS » n'a pas de sens. Premier RCS le 17 mars 2026 ;
-- les messages courts basculent en aout 2026. La ligne ne dit pas si un RCS
-- est une carte ou un RCS simple : seul un corps de plus de 160 octets
-- garantit la carte.
-- Une exception, et c'est le seul tirage au sort : l'invitation a prendre
-- rendez-vous avant chaque appel, envoyee en RCS ou en SMS selon une etiquette
-- tiree au hasard par famille depuis juillet 2026
-- (ab_testing_calendly_invite_rcs / _sms, sur le suivi de la famille).
--
-- CE QUE DEVIENT UN MESSAGE (issue), a partir du statut pose par Spot-Hit :
--   Ouvert        lu (6). RCS seulement, et seulement si le telephone renvoie
--                 l'accuse de lecture : c'est un plancher.
--   Reçu          livre (1) par le canal d'envoi.
--   Remis en SMS  RCS que Spot-Hit a remis par SMS de repli (is_repli_sms),
--                 livre ou envoye. Plancher : voir la limite 3.
--   Non reçu      echec (4) ou expire (5). Plafond : voir la limite 3.
--   Sans accusé   envoye (2), ou reste « en cours » (3) / « en attente » (0)
--                 apres l'heure d'envoi : aucun accuse n'est revenu.
--   Programmé     l'heure d'envoi est posterieure au dernier chargement de la
--                 table : le message n'etait pas encore parti quand on l'a lue.
--                 On compare au dernier chargement et non a l'heure qu'il est,
--                 pour ne pas dire « Sans accusé » d'un message parti depuis.
--
-- « EN COURS » NE VEUT PAS DIRE « PAS ENCORE ENVOYE ». Le statut 3 est pose a
-- la programmation, des que Spot-Hit accepte la campagne (18 jours avant
-- l'envoi en mediane), et l'application l'affiche « Programmé ». Il le reste
-- tant qu'aucun accuse ne revient : 96 % des RCS « Sans accusé » en statut 3
-- n'ont jamais ete modifies apres leur heure d'envoi. C'est donc bien le
-- statut de programmation qui n'a pas ete mis a jour -- mais le message, lui,
-- est parti (controle du 2026-11-10) :
--   - l'heure d'envoi est passee, de plus de 60 jours pour 16 400 d'entre eux ;
--   - chez les parents au telephone RCS sans accuse de lecture, 3,5 % de ces
--     messages sont suivis d'une video lancee par la famille dans les 7 jours,
--     contre 4,1 % des messages « Reçu » et 0,9 % des « Non reçu ».
-- Un message reellement a venir est « Programmé » ici, et hors des dashboards.
-- Cote application, rien ne repasse sur un statut 3 apres l'envoi (le job de
-- rattrapage ne relit que les statuts 0) : c'est la qu'il se corrigerait.
--
-- QUATRE LIMITES DE LA MESURE, a garder en tete avant tout taux :
-- 1. Les accuses RCS n'existent que depuis fin juin 2026. Avant, tout RCS est
--    reste a « envoye » : il sort « Sans accusé ». Livraison et lecture se
--    lisent a partir du 13 juillet 2026, et le repli SMS depuis le 30 juin.
-- 2. PRES D'UN RCS SUR DEUX EST « SANS ACCUSE », ET C'EST L'ACCUSE DE
--    LIVRAISON QUI SE PERD DANS LES GROS ENVOIS, pas le message (analyse du
--    2026-11-10, RCS du 13 juillet au 2 novembre) :
--    - la part depend du nombre de messages partant a la meme minute : 0 %
--      pour un envoi isole (1 a 5 messages), 20 a 26 % de 6 a 2 000, 45 % au-
--      dela de 2 000 -- les salves de 12 h 30 et 14 h, qui portent neuf RCS
--      sur dix. Dans ces salves, un RCS arrive et non ouvert perd son accuse
--      de livraison 86 fois sur 100 ;
--    - l'accuse de lecture, lui, revient plus tard, hors de la salve, et
--      passe : la part d'ouverts ne bouge pas avec la taille de l'envoi ;
--    - rien n'a change de juillet a novembre.
--    L'endroit ou l'accuse se perd (webhook de l'application sature, ou
--    Spot-Hit qui ne l'emet pas) ne se voit pas depuis l'entrepot.
-- 3. LE TELEPHONE DU PARENT EXPLIQUE LE RESTE (analytics.rcs_parents) : 55 %
--    des parents ont un telephone RCS qui renvoie l'accuse de lecture, 26 %
--    un telephone RCS qui ne le renvoie pas, 17 % un telephone sans RCS, qui
--    recoit en SMS de repli. Pour ces derniers l'accuse du SMS se perd aussi,
--    et il ne reste alors que l'echec du RCS : « Remis en SMS » (5 %) est un
--    plancher -- la vraie part est proche de 17 % -- et « Non reçu » un
--    plafond, six de ces echecs sur dix concernant un telephone sans RCS,
--    ou le SMS a vraisemblablement abouti.
-- 4. Pour un SMS, « Sans accusé » a longtemps ete la regle (six SMS sur dix
--    debut 2026) : ne pas comparer les « Reçu » des deux canaux.
--
-- UNE OUVERTURE DE LIEN N'EST PAS UN CLIC. L'application compte une visite a
-- chaque fois que le lien suivi est appele (redirection_url_visits), sans
-- regarder qui l'appelle. Trois constats du 2026-11-10 interdisent d'en faire
-- un taux de clic, et plus encore de comparer SMS et RCS, ou deux periodes :
--   - en SMS, pres de huit premieres ouvertures sur dix tombent dans les cinq
--     minutes qui suivent l'envoi, en un bloc qui se deplace de 20 secondes a
--     2 minutes selon le mois, avec le delai d'acheminement ;
--   - en RCS simple, 77 % des premieres ouvertures tombent a moins de 5
--     secondes de l'accuse de lecture, et 65 % des RCS simples ouverts ont
--     « leur lien ouvert », contre 17 % des cartes pour des contenus proches :
--     le lien s'ouvre quand le message s'affiche (apercu du lien) ;
--   - depuis octobre 2025 un lien ouvert l'est pres de deux fois en moyenne,
--     contre 1,3 auparavant ; et d'octobre 2025 a mi-mars 2026, 14 a 21 % des
--     SMS a lien ont une ouverture plus d'une heure apres l'envoi, contre 6 a
--     9 % avant comme apres, tous contenus confondus. La mesure a change de
--     nature deux fois, sans que les familles y soient pour quelque chose.
-- is_lien_ouvert reste utile comme PREUVE D'ARRIVEE d'un message (un « Sans
-- accusé » dont le lien s'ouvre est arrive), pas comme mesure d'interet. Pour
-- l'interet, la mesure est la video reellement lancee dans l'appli video :
-- fact.messages_videos.
-- Un lien peut resservir dans un second message au meme parent (2 % des
-- liens) : chaque ouverture est comptee au dernier message parti avant elle.
--
-- LA COHORTE est celle du parent au moment de l'envoi : parmi ses enfants, la
-- cohorte demarree le plus recemment a la date du message, a defaut la
-- premiere a venir. Un parent sans enfant en cohorte n'en a pas.
--
-- Rien n'est filtre ici : messages Aircall des accompagnantes (fournisseur),
-- cohortes exclues des analyses (is_cohorte_exclue) et messages a venir
-- restent visibles. Le perimetre des dashboards est pose dans
-- analytics.messages_rcs_sms.
--
-- TABLE depuis le 2026-12-08, comme les modeles RCS lus par les dashboards 125 et
-- 129 : reconstruite par le run de nuit, du lundi au vendredi. Les chiffres
-- s'arretent donc a la derniere nuit, et les messages du vendredi au dimanche
-- n'apparaissent que le lundi. En vue, un onglet mettait jusqu'a 50 secondes.

with chargement as (
    -- jusqu'a quand la table des messages est a jour dans l'entrepot
    select max(loaded_at) as dernier_chargement
    from {{ ref('stg_1001mots_app__text_messages') }}
),

messages as (
    select
        text_messages.*,
        chargement.dernier_chargement
    from {{ ref('stg_1001mots_app__text_messages') }} as text_messages
    cross join chargement
    where text_messages.is_originated_by_app
      and text_messages.parent_id is not null
),

visites as (
    select * from {{ ref('stg_1001mots_app__redirection_url_visits') }}
),

liens as (
    select * from {{ ref('stg_1001mots_app__redirection_urls') }}
),

cibles as (
    select * from {{ ref('stg_1001mots_app__redirection_targets') }}
),

media as (
    select * from {{ ref('stg_1001mots_app__media') }}
),

enfants as (
    select * from {{ ref('child') }}
),

cohortes as (
    select * from {{ ref('groups') }}
),

enfants_du_parent as (
    select parent1_id as parent_id, child_id, family_id, group_id
    from enfants
    where parent1_id is not null
    union
    select parent2_id as parent_id, child_id, family_id, group_id
    from enfants
    where parent2_id is not null
),

-- la cohorte du parent au moment de l'envoi, une ligne par message
rattachement as (
    select
        messages.event_id,
        enfants_du_parent.child_id,
        enfants_du_parent.family_id,
        cohortes.group_id,
        cohortes.group_name,
        cohortes.is_excluded_from_analytics
    from messages
    inner join enfants_du_parent
        on enfants_du_parent.parent_id = messages.parent_id
    left join cohortes
        on cohortes.group_id::string = enfants_du_parent.group_id
    qualify row_number() over (
        partition by messages.event_id
        order by
            iff(cohortes.date_started <= messages.date_occurred, 0, 1),
            iff(cohortes.date_started <= messages.date_occurred, cohortes.date_started, null) desc nulls last,
            cohortes.date_started asc nulls last,
            enfants_du_parent.child_id
    ) = 1
),

-- chaque message a lien, et l'heure du message suivant qui reprend ce lien
messages_a_lien as (
    select
        event_id,
        redirection_url_id,
        occurred_at,
        lead(occurred_at) over (
            partition by redirection_url_id
            order by occurred_at, event_id
        ) as occurred_at_suivant
    from messages
    where redirection_url_id is not null
),

ouvertures as (
    select
        messages_a_lien.event_id,
        count(*)                                                as nb_ouvertures_lien,
        min(visites.occurred_at)                                as horodatage_premiere_ouverture_lien
    from messages_a_lien
    inner join visites
        on visites.redirection_url_id = messages_a_lien.redirection_url_id
        and visites.occurred_at >= messages_a_lien.occurred_at
        and (messages_a_lien.occurred_at_suivant is null
             or visites.occurred_at < messages_a_lien.occurred_at_suivant)
    group by 1
)

select
    messages.event_id                                           as message_id,
    messages.parent_id,
    rattachement.family_id,
    rattachement.child_id,
    rattachement.group_id::string                               as group_id,
    rattachement.group_name                                     as cohort_name,
    coalesce(rattachement.is_excluded_from_analytics, false)    as is_cohorte_exclue,

    messages.date_occurred                                      as date_envoi,
    messages.occurred_at                                        as horodatage_envoi,
    -- cree plus d'une heure avant son envoi : message programme a l'avance
    -- (les envois du programme), par opposition a un envoi immediat
    datediff(minute, messages.created_at, messages.occurred_at) > 60 as is_envoi_programme,

    messages.message_provider                                   as fournisseur,
    iff(messages.spot_hit_rcs_id is not null, 'RCS', 'SMS')     as canal,
    messages.spot_hit_rcs_id is not null                        as is_rcs,
    messages.is_fallback                                        as is_repli_sms,
    coalesce(messages.spot_hit_rcs_id, messages.spot_hit_message_id) as campagne_id,

    messages.spot_hit_status                                    as statut_code,
    decode(messages.spot_hit_status,
           0, 'En attente', 1, 'Livré', 2, 'Envoyé', 3, 'En cours',
           4, 'Échec', 5, 'Expiré', 6, 'Lu')                    as statut_application,
    case
        when messages.occurred_at > messages.dernier_chargement then 'Programmé'
        when messages.spot_hit_status = 6 then 'Ouvert'
        when messages.spot_hit_status in (4, 5) then 'Non reçu'
        when messages.is_fallback and messages.spot_hit_status in (1, 2) then 'Remis en SMS'
        when messages.spot_hit_status = 1 then 'Reçu'
        else 'Sans accusé'
    end                                                         as issue,
    messages.rcs_error_code                                     as motif_echec_code,
    case messages.rcs_error_code
        when 'USER_UNAVAILABLE' then 'Téléphone injoignable'
        when 'CLIENT_MESSAGE_EXPIRED' then 'Délai de remise dépassé'
        when 'CHANNEL_INTERNAL_ISSUE' then 'Incident chez l''opérateur'
        when 'CHANNEL_OTHER_ISSUE' then 'Incident chez l''opérateur'
        when 'CHANNEL_UNAVAILABLE' then 'Incident chez l''opérateur'
        when 'CHANNEL_REJECTED' then 'Refusé par l''opérateur'
        when 'USER_UKNOWN' then 'Numéro inconnu du RCS'
        when 'USER_BLOCKED' then 'Expéditeur bloqué par le parent'
        else messages.rcs_error_code
    end                                                         as motif_echec,

    messages.body_bytesize                                      as nb_octets,
    messages.body_bytesize <= 160                               as is_message_court,
    messages.is_support_module_message,

    messages.redirection_url_id is not null                     as is_avec_lien,
    messages.redirection_url_id,
    liens.redirection_target_id,
    media.name                                                  as lien_cible,
    case media.type
        when 'Media::Video' then 'Vidéo'
        when 'Media::Form' then 'Formulaire'
    end                                                         as lien_type,
    -- une ouverture de lien n'est pas un clic : voir l'en-tete
    coalesce(ouvertures.nb_ouvertures_lien, 0)                  as nb_ouvertures_lien,
    ouvertures.horodatage_premiere_ouverture_lien,
    coalesce(ouvertures.nb_ouvertures_lien, 0) > 0              as is_lien_ouvert
from messages
left join rattachement
    on rattachement.event_id = messages.event_id
left join liens
    on liens.redirection_url_id = messages.redirection_url_id
left join cibles
    on cibles.redirection_target_id = liens.redirection_target_id
left join media
    on media.medium_id = cibles.medium_id
left join ouvertures
    on ouvertures.event_id = messages.event_id
