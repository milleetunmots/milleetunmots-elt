{{ config(materialized='view') }}

-- Les memes contenus, un an plus tard : une ligne par contenu video et par
-- saison, avec ses messages et ses videos lancees en 2025 (tout partait en
-- SMS) et en 2026. Sert la carte « Mêmes contenus, un an plus tard » du
-- dashboard « Le RCS dans le programme » : a contenu egal, une video est-elle
-- plus souvent lancee quand le message arrive en RCS ?
--
-- POURQUOI CE MONTAGE. Ce qui part en RCS et ce qui reste en SMS ne sont pas
-- les memes contenus (le canal depend de l'image et de la longueur du
-- message), et en 2026 les contenus restes en SMS sont de loin les plus
-- regardes : comparer les deux canaux sur un meme mois compare des contenus.
-- Ici chaque contenu est compare a lui-meme, a la meme saison, un an plus tot.
--
-- DEUX GROUPES :
--   Passés en RCS   en SMS en 2025, en RCS en 2026 (50 messages au moins de
--                   chaque cote) ;
--   Restés en SMS   en SMS les deux annees (50 au moins de chaque cote, moins
--                   de 10 RCS en 2026). C'est le temoin : il dit ce qui a
--                   change d'une annee a l'autre sans le RCS -- les familles,
--                   la saison, l'appli.
--
-- DEUX SAISONS, d'avril a juillet et d'aout a octobre. Le RCS a demarre mi-
-- mars 2026 : avant avril 2026 il n'y a rien a comparer. Une troisieme saison,
-- novembre a fevrier, pourra s'ajouter en mars 2027 ; apres, l'annee d'avant
-- contiendra deja du RCS et le montage ne tiendra plus.
--
-- LE TAUX DE 2025 SE LIT A MIX EGAL. nb_videos_attendues_2026 est le nombre de
-- videos que les messages de 2026 auraient fait lancer au taux de 2025 du meme
-- contenu. Taux d'un groupe, en ratio de sommes :
--   un an plus tot : sum(nb_videos_attendues_2026) / sum(nb_messages_2026)
--   en 2026        : sum(nb_videos_2026)           / sum(nb_messages_2026)
--
-- CE QUE CA VAUT (lecture du 2026-11-10). Passés en RCS : 1,85 % -> 3,48 %
-- d'avril a juillet, 2,75 % -> 3,61 % d'aout a octobre. Restés en SMS : 5,24 %
-- -> 4,90 % et 5,56 % -> 4,95 %. Rapporte au temoin, le passage au RCS
-- multiplie les videos lancees par 2,0 [1,6 ; 2,6] puis par 1,5 [1,2 ; 1,8]
-- (intervalles a 95 %, reechantillonnage des contenus). Le resultat tient avec
-- une fenetre de 3 jours et avec « video vue a moitie ».
-- CORRECTION DU 2026-12-08 : CETTE HAUSSE N'EST PAS ATTRIBUABLE AU RCS. Les memes
-- contenus etaient deja en hausse de janvier a mi-mars 2026, avant tout RCS
-- (x 1,34, temoin x 1,19), et 2025 etait une annee basse pour eux (x 0,69 contre
-- 2024). Juste avant / juste apres le passage : aucun ecart (rcs_comparaisons).
-- CE N'EST PAS UN TIRAGE AU SORT : les contenus passes en RCS ont aussi gagne
-- une image, parfois un texte retouche, et ce sont d'autres familles. Un
-- second montage va dans le meme sens, sans conclure seul : depuis juillet
-- 2026, pour les memes messages RCS, les parents dont le telephone recoit le
-- RCS lancent plus de videos que ceux qui le recoivent en SMS de repli, une
-- fois corrige leur ecart habituel (x 1,24 [0,91 ; 1,76] pour les cartes).

with messages as (
    select *
    from {{ ref('messages_videos') }}
    where not is_cohorte_exclue
      and is_recul_complet
),

saisons as (
    select column1 as saison, column2 as saison_rang, column3 as mois_debut, column4 as mois_fin
    from values
        ('avril à juillet', 1, 4, 7),
        ('août à octobre', 2, 8, 10)
),

par_contenu as (
    select
        saisons.saison,
        saisons.saison_rang,
        messages.contenu_id,
        max(messages.contenu)                                               as contenu,
        count_if(year(messages.date_envoi) = 2025 and not messages.is_rcs)  as nb_messages_2025,
        count_if(year(messages.date_envoi) = 2025 and not messages.is_rcs
                 and messages.is_video_lancee_7j)                           as nb_videos_2025,
        count_if(year(messages.date_envoi) = 2026 and not messages.is_rcs)  as nb_sms_2026,
        count_if(year(messages.date_envoi) = 2026 and not messages.is_rcs
                 and messages.is_video_lancee_7j)                           as nb_videos_sms_2026,
        count_if(year(messages.date_envoi) = 2026 and messages.is_rcs)      as nb_rcs_2026,
        count_if(year(messages.date_envoi) = 2026 and messages.is_rcs
                 and messages.is_video_lancee_7j)                           as nb_videos_rcs_2026
    from messages
    inner join saisons
        on month(messages.date_envoi) between saisons.mois_debut and saisons.mois_fin
    where year(messages.date_envoi) in (2025, 2026)
    group by 1, 2, 3
),

groupes as (
    select
        *,
        case
            when nb_messages_2025 >= 50 and nb_rcs_2026 >= 50 then 'Passés en RCS'
            when nb_messages_2025 >= 50 and nb_sms_2026 >= 50 and nb_rcs_2026 < 10 then 'Restés en SMS'
        end                                                                 as groupe
    from par_contenu
)

select
    saison,
    saison_rang,
    groupe,
    iff(groupe = 'Passés en RCS', 1, 2)                                     as groupe_rang,
    contenu_id,
    contenu,
    nb_messages_2025,
    nb_videos_2025,
    iff(groupe = 'Passés en RCS', nb_rcs_2026, nb_sms_2026)                 as nb_messages_2026,
    iff(groupe = 'Passés en RCS', nb_videos_rcs_2026, nb_videos_sms_2026)   as nb_videos_2026,
    iff(groupe = 'Passés en RCS', nb_rcs_2026, nb_sms_2026)
        * nb_videos_2025 / nb_messages_2025                                 as nb_videos_attendues_2026
from groupes
where groupe is not null
