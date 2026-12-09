use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::model::EntryDataType;
use crate::model::metadata::{
    MetadataAudio, MetadataDir, MetadataImage, MetadataTabular, MetadataText, MetadataVideo,
};

/// Merkle nodes store this without field names, so it decodes as the first variant whose fields
/// line up, and a variant's position matters: see `GenericMetadata::into_variant_for`.
#[derive(Deserialize, Serialize, Debug, Clone, ToSchema)]
#[serde(untagged)]
pub enum GenericMetadata {
    MetadataDir(MetadataDir),
    MetadataText(MetadataText),
    MetadataImage(MetadataImage),
    MetadataVideo(MetadataVideo),
    MetadataAudio(MetadataAudio),
    MetadataTabular(MetadataTabular),
}

impl GenericMetadata {
    /// The metadata in the variant a file of `data_type` records: audio metadata that decoded as
    /// `MetadataVideo`, whose fields line up with it, becomes `MetadataAudio`, field for field.
    pub(crate) fn into_variant_for(self, data_type: &EntryDataType) -> Self {
        match (self, data_type) {
            (GenericMetadata::MetadataVideo(MetadataVideo { video }), EntryDataType::Audio) => {
                GenericMetadata::MetadataAudio(MetadataAudio::new(
                    video.num_seconds,
                    video.width,
                    video.height,
                ))
            }
            (metadata, _) => metadata,
        }
    }
}

impl std::fmt::Display for GenericMetadata {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            GenericMetadata::MetadataDir(metadata) => write!(f, "{metadata}"),
            GenericMetadata::MetadataText(metadata) => write!(f, "{metadata}"),
            GenericMetadata::MetadataImage(metadata) => write!(f, "{metadata}"),
            GenericMetadata::MetadataVideo(metadata) => write!(f, "{metadata}"),
            GenericMetadata::MetadataAudio(metadata) => write!(f, "{metadata}"),
            GenericMetadata::MetadataTabular(metadata) => write!(f, "{metadata}"),
        }
    }
}
