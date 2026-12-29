//! One trip through an ACME order: account, authorizations, challenges,
//! CSR, chain.

use std::path::Path;
use std::time::Duration;

use instant_acme::{
    Account, AccountCredentials, AuthorizationStatus, ChallengeType, Identifier, NewAccount,
    NewOrder, OrderStatus, RetryPolicy,
};

use super::cache;
use super::http::AcmeHttp;
use super::resolver::Resolver;
use super::{Challenge, Settings};
use crate::error::{Error, Result};

fn acme_err(stage: &str) -> impl Fn(instant_acme::Error) -> Error + '_ {
    move |e| Error::InternalServerError(format!("acme: {stage}: {e}"))
}

/// Load the cached account for this directory, or register one.
async fn account(settings: &Settings, folder: &Path) -> Result<Account> {
    let http = AcmeHttp::new(settings.directory_ca.as_deref())?;
    let path = folder.join("account.json");

    if let Ok(text) = std::fs::read(&path) {
        match serde_json::from_slice::<AccountCredentials>(&text) {
            Ok(creds) => {
                return Account::builder_with_http(Box::new(http))
                    .from_credentials(creds)
                    .await
                    .map_err(acme_err("restoring the account"));
            }
            Err(e) => log::warn!("acme: {} unreadable ({e}), registering again", path.display()),
        }
    }

    let contacts: Vec<&str> = settings.contacts.iter().map(String::as_str).collect();
    let (account, creds) = Account::builder_with_http(Box::new(http))
        .create(
            &NewAccount {
                contact: &contacts,
                terms_of_service_agreed: true,
                only_return_existing: false,
            },
            settings.directory.clone(),
            None,
        )
        .await
        .map_err(acme_err("registering an account"))?;
    let json = serde_json::to_vec_pretty(&creds)?;
    cache::write_private(&path, &json)?;
    log::info!("acme: registered an account with {}", settings.directory);
    Ok(account)
}

/// Order a certificate for every configured domain. Returns the PEM to
/// cache: key first, then the chain.
pub(crate) async fn issue(settings: &Settings, resolver: &Resolver, folder: &Path) -> Result<String> {
    let account = account(settings, folder).await?;
    let ids: Vec<Identifier> = settings.domains.iter().cloned().map(Identifier::Dns).collect();
    let mut order = account
        .new_order(&NewOrder::new(&ids))
        .await
        .map_err(acme_err("new order"))?;

    let wanted = match settings.challenge {
        Challenge::TlsAlpn01 => ChallengeType::TlsAlpn01,
        Challenge::Http01(_) => ChallengeType::Http01,
    };

    let result = async {
        let mut authorizations = order.authorizations();
        while let Some(authz) = authorizations.next().await {
            let mut authz = authz.map_err(acme_err("authorization"))?;
            match authz.status {
                AuthorizationStatus::Pending => {}
                AuthorizationStatus::Valid => continue,
                other => {
                    return Err(Error::InternalServerError(format!(
                        "acme: authorization is {other:?}"
                    )))
                }
            }
            let mut challenge = authz.challenge(wanted.clone()).ok_or_else(|| {
                Error::InternalServerError(format!("acme: the server offers no {wanted:?} challenge"))
            })?;
            let domain = challenge.identifier().to_string();
            let key_auth = challenge.key_authorization();
            match wanted {
                ChallengeType::TlsAlpn01 => {
                    resolver.set_alpn_challenge(&domain, key_auth.digest().as_ref())?
                }
                _ => resolver.set_http_token(&challenge.token, key_auth.as_str()),
            }
            challenge.set_ready().await.map_err(acme_err("challenge ready"))?;
        }

        let retries = RetryPolicy::new()
            .initial_delay(Duration::from_millis(250))
            .timeout(Duration::from_secs(120));
        let status = order.poll_ready(&retries).await.map_err(acme_err("validation"))?;
        if status != OrderStatus::Ready {
            return Err(Error::InternalServerError(format!(
                "acme: order ended {status:?}, the challenge did not validate"
            )));
        }

        let rc = |e: rcgen::Error| Error::InternalServerError(format!("acme: csr: {e}"));
        let mut params = rcgen::CertificateParams::new(settings.domains.clone()).map_err(rc)?;
        params.distinguished_name = rcgen::DistinguishedName::new();
        let key = rcgen::KeyPair::generate().map_err(rc)?;
        let csr = params.serialize_request(&key).map_err(rc)?;
        order.finalize_csr(csr.der()).await.map_err(acme_err("finalize"))?;
        let chain = order.poll_certificate(&retries).await.map_err(acme_err("certificate"))?;
        Ok(format!("{}{}", key.serialize_pem(), chain))
    }
    .await;

    resolver.clear_challenges();
    result
}
