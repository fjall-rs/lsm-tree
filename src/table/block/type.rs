// Copyright (c) 2025-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum BlockType {
    Data,
    Index,
    Filter,
    Meta,
}

impl From<BlockType> for u8 {
    fn from(val: BlockType) -> Self {
        match val {
            BlockType::Data => 0,
            BlockType::Index => 1,
            BlockType::Filter => 2,
            BlockType::Meta => 3,
        }
    }
}

impl TryFrom<u8> for BlockType {
    type Error = crate::Error;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Data),
            1 => Ok(Self::Index),
            2 => Ok(Self::Filter),
            3 => Ok(Self::Meta),
            _ => Err(crate::Error::InvalidTag(("BlockType", value))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_log::test;

    #[test]
    fn block_type_roundtrip() -> crate::Result<()> {
        for block_type in [
            BlockType::Data,
            BlockType::Index,
            BlockType::Filter,
            BlockType::Meta,
        ] {
            assert_eq!(block_type, BlockType::try_from(u8::from(block_type))?);
        }

        Ok(())
    }

    #[test]
    fn block_type_invalid() {
        assert!(matches!(
            BlockType::try_from(4),
            Err(crate::Error::InvalidTag(("BlockType", 4))),
        ));
    }
}
