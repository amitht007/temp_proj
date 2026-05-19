use aes::Aes256;
use base64::{engine::general_purpose, Engine as _};
use cbc::cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use cbc::{Decryptor, Encryptor};
use rand::{rngs::OsRng, RngCore};

use crate::core::types::{AppError, AppResult};

type Aes256CbcEnc = Encryptor<Aes256>;
type Aes256CbcDec = Decryptor<Aes256>;

/// Encrypts payload using AES-256-CBC with PKCS7 padding
/// Output = Base64( IV + CipherText )
pub fn encrypt(base64_key: &str, payload: &str) -> AppResult<String> {
    // 1. Decode Base64 key
    let key = general_purpose::STANDARD
        .decode(base64_key)
        .map_err(|_| AppError::Connector("Invalid base64 encryption key".into()))?;

    if key.len() != 32 {
        return Err(AppError::Connector(
            "Key must be 32 bytes for AES-256".into(),
        ));
    }

    // 2. Generate random IV (16 bytes)
    let mut iv = [0u8; 16];
    OsRng.fill_bytes(&mut iv);

    // 3. Prepare plaintext with PKCS7 padding
    let mut buffer = payload.as_bytes().to_vec();
    let pos = buffer.len();
    let block_size = 16;
    let padding_len = block_size - (pos % block_size);
    buffer.resize(pos + padding_len, padding_len as u8);

    // 4. Encrypt
    let cipher = Aes256CbcEnc::new_from_slices(&key, &iv)
        .map_err(|_| AppError::Connector("AES cipher initialization failed".into()))?;

    cipher
        .encrypt_padded_mut::<block_padding::Pkcs7>(&mut buffer, pos)
        .map_err(|_| AppError::Connector("AES encryption failed".into()))?;

    // 5. Concatenate IV + CipherText
    let mut result = Vec::with_capacity(iv.len() + buffer.len());
    result.extend_from_slice(&iv);
    result.extend_from_slice(&buffer);

    // 6. Base64 encode
    Ok(general_purpose::STANDARD.encode(result))
}

/// Decrypts Base64( IV + CipherText )
pub fn decrypt(encrypted_b64: &str, base64_key: &str) -> AppResult<String> {
    // 1. Decode Base64 input
    let data = general_purpose::STANDARD
        .decode(encrypted_b64)
        .map_err(|_| AppError::Connector("Invalid base64 encrypted payload".into()))?;

    if data.len() <= 16 {
        return Err(AppError::Connector("Encrypted payload too short".into()));
    }

    // 2. Split IV and CipherText
    let (iv, cipher_text) = data.split_at(16);

    // 3. Decode key
    let key = general_purpose::STANDARD
        .decode(base64_key)
        .map_err(|_| AppError::Connector("Invalid base64 encryption key".into()))?;

    if key.len() != 32 {
        return Err(AppError::Connector(
            "Key must be 32 bytes for AES-256".into(),
        ));
    }

    // 4. Decrypt
    let cipher = Aes256CbcDec::new_from_slices(&key, iv)
        .map_err(|_| AppError::Connector("AES cipher initialization failed".into()))?;

    let mut buffer = cipher_text.to_vec();
    let decrypted = cipher
        .decrypt_padded_mut::<block_padding::Pkcs7>(&mut buffer)
        .map_err(|_| AppError::Connector("AES decryption failed".into()))?;

    let plaintext = String::from_utf8(decrypted.to_vec())
        .map_err(|_| AppError::Connector("Invalid UTF-8 in decrypted data".into()))?;

    // 5. Remove noise (as per document)
    Ok(remove_noise(&plaintext))
}

/// Removes trailing junk after last '}' or ']'
fn remove_noise(data: &str) -> String {
    let last_curly = data.rfind('}');
    let last_square = data.rfind(']');
    let last = last_curly.max(last_square);

    match last {
        Some(i) => data[..=i].to_string(),
        None => data.to_string(),
    }
}
