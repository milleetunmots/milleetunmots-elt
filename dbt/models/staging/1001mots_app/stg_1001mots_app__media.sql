{{ config(materialized='view') }}

-- Les contenus de l'application : videos, formulaires, images, et les lots de
-- messages (Media::TextMessagesBundle, jusqu'a trois messages par lot).
--
-- Un lot porte les gabarits de cartes RCS : pour chaque message qui a une
-- image, l'application cree un modele chez Spot-Hit et range son identifiant
-- dans rcs_mediaN_id. Titre de la carte (rcs_titleN) et libelle du bouton
-- (rcs_cta_titleN) sont facultatifs : vides, la carte affiche « 1001mots » et
-- « Cliquez ici ».
-- Vue, pour les memes raisons que stg_1001mots_app__text_messages.

with source as (
    select *
    from {{ source('mots_app', 'media') }}
    where _sdc_deleted_at is null
)

select
    id::string              as medium_id,
    type::string            as type,
    name::string            as name,
    folder_id::string       as folder_id,
    url::string             as url,
    -- identifiant Airtable du contenu dans l'adresse d'une video de l'appli
    -- (…bubbleapps.io?nom=rec…) : c'est lui qu'on retrouve dans les sessions
    regexp_substr(url, 'nom=(rec[A-Za-z0-9]+)', 1, 1, 'e')::string as video_app_content_id,
    body1::string           as body1,
    body2::string           as body2,
    body3::string           as body3,
    image1_id::string       as image1_id,
    image2_id::string       as image2_id,
    image3_id::string       as image3_id,
    link1_id::string        as link1_id,
    link2_id::string        as link2_id,
    link3_id::string        as link3_id,
    rcs_media1_id::string   as rcs_media1_id,
    rcs_media2_id::string   as rcs_media2_id,
    rcs_media3_id::string   as rcs_media3_id,
    rcs_title1::string      as rcs_title1,
    rcs_title2::string      as rcs_title2,
    rcs_title3::string      as rcs_title3,
    rcs_cta_title1::string  as rcs_cta_title1,
    rcs_cta_title2::string  as rcs_cta_title2,
    rcs_cta_title3::string  as rcs_cta_title3,
    to_date(
            nullif(created_at::string, '')
    ) as date_created,
    to_date(
            nullif(updated_at::string, '')
    ) as date_updated,
    to_date(
            nullif(discarded_at::string, '')
    ) as date_discarded
from source
