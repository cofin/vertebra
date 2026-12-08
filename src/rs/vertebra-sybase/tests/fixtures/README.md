# Sybase ASE TDS 5.0 Golden Wire Fixtures

Captured directly from a live SAP Adaptive Server Enterprise container via `tools/scripts/capture_sybase_fixtures.py` using a host TCP recording proxy between SAP `isql` and the ASE server.

## Capture Metadata

- **Container Image**: `datagrip/sybase:16.0` (`linux/amd64`)
- **Capture Date**: `2026-12-08`
- **Reference Client (`isql -v`)**: `SAP CTISQL Utility/16.0 SP02 PL02/P-EBF25246/DRV.16.0.02.02/Linux x86_64/BUILD1600-010/64bit` (`-J utf8`)
- **Credentials**: Throwaway container default (`sa` / `myPassword`)
- **Query**:
  ```sql
  SELECT CAST(7 AS INT) AS i,
         CAST(-12.34 AS NUMERIC(10,2)) AS n,
         CONVERT(MONEY, -1.0) AS m,
         CAST('hé' AS UNIVARCHAR(8)) AS u,
         CAST('x' AS UNITEXT) AS ut,
         CAST('2026-12-05 12:34:56.789012' AS BIGDATETIME) AS bdt,
         CAST('12:34:56.123456' AS BIGTIME) AS bt,
         CAST(NULL AS VARCHAR(8)) AS v,
         CAST(1 AS BIT) AS b
  ```

## Recorded Files and Observed Wire Layout

| File | Bytes | Contents |
| --- | ---: | --- |
| `login_plain_client.bin` | 619 | Two `TDS_LOGIN` (`0x02`) packets (512 + 107 bytes, 603-byte payload: 568-byte login record + 35-byte `TDS_CAPABILITY` `0xE2`). |
| `login_plain_server.bin` | 166 | Plain login reply (`0x04`): `TDS_ENVCHANGE` (`master`, packet size `2048`), `TDS_EED` (5701 database context), `TDS_LOGINACK` (`status = 5`), `TDS_CAPABILITY`, and final `TDS_DONE`. |
| `login_encrypt_client.bin` | 947 | Encrypted login (`isql -X`): `TDS_LOGIN` (`0x02`, `lseclogin = 0xA1` at offset `514`, empty `lpw`) followed by `TDS_NORMAL` (`0x0F`, 320-byte payload) carrying `TDS_MSG_SEC_LOGPWD3` (`31`) and `TDS_MSG_SEC_REMPWD3` (`32`). |
| `login_encrypt_server.bin` | 538 | Round 1 (`0x0F`): `TDS_LOGINACK` (`status = 7`, `TDS_LOG_NEGOTIATE`), `TDS_MSG` (`msg_id = 30`, `TDS_MSG_SEC_ENCRYPT3`), `TDS_PARAMFMT` (`0xEC`), `TDS_PARAMS` (`0xD7`, cipher suite `1` RSA-OAEP-SHA1, PKCS#1 RSA public key PEM, 32-byte nonce), and `TDS_DONE`. Round 2 (`0x04`): `TDS_ENVCHANGE`, `TDS_LOGINACK` (`status = 5`), `TDS_CAPABILITY`, and final `TDS_DONE`. |
| `select_types_client.bin` | 319 | `TDS_NORMAL` (`0x0F`) containing `TDS_LANGUAGE` (`0x21`) for the nine-column `SELECT` query. |
| `select_types_server.bin` | 210 | `TDS_REPLY` (`0x04`, 202-byte payload) containing `TDS_ROWFMT` (`0xEE`), one `TDS_ROW` (`0xD1`), and final `TDS_DONE` (`0xFD`). |

## Observed Protocol Details

- **LOGIN record length**: `568` bytes preceding `TDS_CAPABILITY` (`0xE2`), `603` bytes total login payload.
- **Row format token**: `TDS_ROWFMT` (`0xEE`) for the nine-column `SELECT`.
- **Negotiation message ID**: `datagrip/sybase:16.0` (ASE 16.0 SP02) sends `TDS_MSG_SEC_ENCRYPT3` (`30`) after `TDS_LOG_NEGOTIATE` (`7`) with cipher suite `1` (RSA-OAEP-SHA1), PKCS#1 RSA public key PEM, and a 32-byte nonce. `vertebra-sybase` supports both `ENCRYPT3` (`30`, `LOGPWD3` + `REMPWD3`) and `ENCRYPT4` (`35`, `LOGPWD3` + `REMPWD3` + `SYMKEY`) and rejects legacy `ENCRYPT` (`1`) and `ENCRYPT2` (`14`).
- **`UNITEXT` format**: Encoded as native `TDS_UNITEXT` (`0xAE`, usertype `36` / `0x24`, `max_len = 0x00008000`, 2-byte table name length `0x0000`, 1-byte locale `0x00`) with 16-byte textptr, 8-byte timestamp, 4-byte byte length, and UTF-16LE payload (`78 00` for `'x'`).
- **`UNIVARCHAR` format**: Encoded as `TDS_LONGBINARY` (`0xE1`, usertype `35` / `0x23`) carrying UTF-16LE bytes.
- **`BIGDATETIMEN` (`0xBB`) and `BIGTIMEN` (`0xBC`) format bytes**: `08 06 00` (`max_len = 8`, `precision = 6`, `locale_len = 0`), followed in `TDS_ROW` by length byte `0x08` and an 8-byte little-endian unsigned microsecond count.

## Regenerating Fixtures

```bash
uv run python tools/scripts/capture_sybase_fixtures.py --out src/rs/vertebra-sybase/tests/fixtures
```
