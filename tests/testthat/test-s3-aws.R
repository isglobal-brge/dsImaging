# These recordings contain invented credentials and synthetic response bodies.
# Paws still performs endpoint resolution, SigV4 signing, STS response parsing
# and credential-provider chaining; only its HTTP transport is replaced.
record_s3_http <- function(env, sts = FALSE) {
  function(request) {
    env$requests <- c(env$requests,list(request))
    body <- if (grepl('sts',request$url$host,fixed=TRUE)) {
      env$roles <- (env$roles %||% 0L)+1L
      paste0('<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">',
        '<AssumeRoleResult><Credentials><AccessKeyId>ROLE',env$roles,'</AccessKeyId>',
        '<SecretAccessKey>recorded-role-secret</SecretAccessKey><SessionToken>token-',env$roles,'</SessionToken>',
        '<Expiration>2099-12-03T00:00:00Z</Expiration></Credentials>',
        '<AssumedRoleUser><Arn>arn:aws:sts::123456789012:assumed-role/test/session</Arn>',
        '<AssumedRoleId>test:session</AssumedRoleId></AssumedRoleUser></AssumeRoleResult></AssumeRoleResponse>')
    } else ''
    paws.common:::HttpResponse(status_code=200L,
      header=list('Content-Length'='16','X-Amz-Version-Id'='recorded-version'),
      body=charToRaw(body),content_length=nchar(body))
  }
}

test_that('signing region never rewrites institution hosts and partitions use SDK endpoints', {
  env<-new.env();env$requests<-list()
  local_mocked_bindings(issue=record_s3_http(env),.package='paws.common')
  configs<-list(
    list(endpoint='https://objects.hospital.example:9443',region='eu-west-1',addressing_style='path'),
    list(endpoint='https://objects.hospital.example',region='eu-west-1',addressing_style='virtual'),
    list(endpoint='',region='cn-north-1',addressing_style='virtual'),
    list(endpoint='',region='us-gov-west-1',addressing_style='virtual'),
    list(endpoint='https://s3-fips.us-gov-west-1.amazonaws.com',region='us-gov-west-1',addressing_style='path'))
  hosts<-c('objects.hospital.example:9443','test-bucket.objects.hospital.example',
    'test-bucket.s3.cn-north-1.amazonaws.com.cn','test-bucket.s3.us-gov-west-1.amazonaws.com',
    's3-fips.us-gov-west-1.amazonaws.com')
  for(i in seq_along(configs)) {
    cfg<-c(configs[[i]],list(access_key='TESTACCESS',secret_key='test-secret',session_token='temporary-token'))
    expect_equal(dsImaging:::.s3_head(cfg,'test-bucket','prefix/scan file.bin')$size,16)
    request<-tail(env$requests,1)[[1]]
    expect_equal(request$url$host,hosts[[i]])
    expect_match(request$header$Authorization,paste0('/',cfg$region,'/s3/aws4_request'),fixed=TRUE)
    expect_equal(request$header[['X-Amz-Security-Token']] %||% request$header[['x-amz-security-token']], 'temporary-token')
    expect_true(any(tolower(names(request$header))=='x-amz-content-sha256'))
  }
  expect_identical(dsImaging:::.auto_region('https://objects.hospital.example',''),'')
  withr::local_envvar(c(AWS_STS_REGIONAL_ENDPOINTS='regional',AWS_DEFAULT_REGION='us-east-1'))
  for(region in list(NULL,'')) {
    cfg<-list(endpoint='https://objects.hospital.example',region=region,
      access_key='TESTACCESS',secret_key='test-secret')
    expect_equal(dsImaging:::.s3_head(cfg,'test-bucket','key')$size,16)
    expect_equal(tail(env$requests,1)[[1]]$url$host,'objects.hospital.example')
    expect_equal(Sys.getenv('AWS_STS_REGIONAL_ENDPOINTS'),'regional')
  }
})

test_that('profile chains assume roles and propagate refreshed temporary credentials', {
  env<-new.env();env$requests<-list()
  local_mocked_bindings(issue=record_s3_http(env),.package='paws.common')
  config<-withr::local_tempfile();creds<-withr::local_tempfile()
  writeLines(c('[profile reader]','role_arn=arn:aws:iam::123456789012:role/reader',
    'source_profile=intermediate','region=eu-west-1','[profile intermediate]',
    'role_arn=arn:aws:iam::123456789012:role/intermediate','source_profile=base'),config)
  writeLines(c('[base]','aws_access_key_id=BASEKEY','aws_secret_access_key=base-secret'),creds)
  withr::local_envvar(c(AWS_CONFIG_FILE=config,AWS_SHARED_CREDENTIALS_FILE=creds,
    AWS_ACCESS_KEY_ID=NA,AWS_SECRET_ACCESS_KEY=NA,AWS_SESSION_TOKEN=NA,
    AWS_EC2_METADATA_DISABLED='true'))
  cfg<-list(profile='reader',region='eu-west-1',endpoint='')
  before<-Sys.getenv('AWS_PROFILE',unset=NA_character_)
  expect_equal(dsImaging:::.s3_head(cfg,'test-bucket','key')$size,16)
  expect_equal(env$roles,2L)
  s3<-tail(env$requests,1)[[1]]
  expect_match(s3$header$Authorization,'Credential=ROLE2/',fixed=TRUE)
  expect_equal(s3$header[['X-Amz-Security-Token']] %||% s3$header[['x-amz-security-token']],'token-2')
  expect_equal(dsImaging:::.s3_head(cfg,'test-bucket','key')$size,16)
  expect_equal(env$roles,4L)
  expect_identical(Sys.getenv('AWS_PROFILE',unset=NA_character_),before)
})

test_that('resource tokens remain only in the Resource and reads keep version and range', {
  env<-new.env();env$requests<-list()
  local_mocked_bindings(issue=record_s3_http(env),.package='paws.common')
  resource<-resourcer::newResource('images','imaging+dataset://dataset',identity='ACCESS',
    secret='{"secret_access_key":"secret","session_token":"token"}')
  backend<-storage_backend('s3',list(resource=resource,endpoint='https://objects.hospital.example',region='eu-west-1'))
  cfg<-dsImaging:::.resolve_backend_s3_config(backend)
  expect_equal(cfg$session_token,'token')
  expect_null(backend$config$session_token)
  dsImaging:::.s3_download(cfg,'test-bucket','image',tempfile(),version_id='v+1',range=c(4,9))
  request<-tail(env$requests,1)[[1]]
  expect_match(request$url$raw_query,'versionId=v%2B1',fixed=TRUE)
  expect_equal(request$header$Range,'bytes=4-9')
  for(sse in c('AES256','aws:kms')) {
    file<-withr::local_tempfile();writeLines('data',file)
    encrypted<-c(cfg,list(sse=sse,kms_key_id=if(sse=='aws:kms')'key-alias' else NULL))
    dsImaging:::.s3_upload(encrypted,file,'test-bucket','image')
    request<-tail(env$requests,1)[[1]]
    headers <- stats::setNames(request$header,tolower(names(request$header)))
    expect_equal(headers[['x-amz-server-side-encryption']],sse)
    if(sse=='aws:kms') expect_equal(headers[['x-amz-server-side-encryption-aws-kms-key-id']],'key-alias')
  }
})
