use bytes::Bytes;

use crate::keyspace::portable::{Input, bad_data, write_string};
use crate::resp::Reply;

use super::{parse, text};

pub(crate) const TAG: u8 = 7;
const RDB_LENGTH_U64: u8 = 0x81;
const MODULE_STRING: u8 = 5;
const MODULE_END: u8 = 0;
// Redis RDB module type name KvslateJS, encoding version 1.
const MODULE_ID: u64 = 0x2afb_256a_d789_4801;

pub(crate) fn encode(out: &mut Vec<u8>, document: &[u8]) {
    out.extend_from_slice(&[TAG, RDB_LENGTH_U64]);
    out.extend_from_slice(&MODULE_ID.to_be_bytes());
    out.push(MODULE_STRING);
    write_string(out, document);
    out.push(MODULE_END);
}

pub(crate) fn decode(reader: &mut Input) -> Result<Bytes, Reply> {
    if reader.number()? != MODULE_ID {
        return Err(Reply::error("ERR unsupported Kvslate DUMP payload type"));
    }
    if reader.number()? != u64::from(MODULE_STRING) {
        return Err(bad_data());
    }
    let document = reader.string()?;
    if reader.number()? != u64::from(MODULE_END) {
        return Err(bad_data());
    }
    reader.finish()?;
    text::store(&parse(&document)?)
}
