
with mazuria_pb_raw_transactions as (

	select 
		*
	from {{ source('raw', 'mazuria_pb_raw_transactions') }}

),

final as (

	select 
        (data::json->>'ID')::varchar as transaction_id,
        --(data::json->>'ID')::bigint as transaction_id,
        TO_DATE(data::json->>'DAT_KL', 'DD.MM.YYYY') as transaction_date,
        TO_TIMESTAMP(data::json->>'DATE_TIME_DAT_OD_TIM_P', 'DD.MM.YYYY HH24:MI') AS transaction_timestamp,
        data::json->>'CCY' as currency,
        (data::json->>'SUM')::decimal as total_sum,
        data::json->>'OSND' as comment,
        data::json->>'REFN' as ref_type,
        data::json->>'DOC_TYP' as doc_type,
        data::json->>'TRANTYPE' as transaction_type_code,
        (data::json->>'REF')::varchar as ref_number,
        (data::json->>'UETR')::varchar as uetr,
        data::json->>'ULTMT' as ultmt,
        data::json->>'DAT_OD' as date_recipient,
        (data::json->>'NUM_DOC')::varchar as doc_number,
        data::json->>'AUT_CNTR_MFO_NAME' as aut_cntr_mfo_name,
        data::json->>'loaded_at' as loaded_at,
        'card' as payment_type

        -- data::json->>'TIM_P' as time_pr,
        -- (data::json->>'SUM_E')::decimal as sum_e,
        -- data::json->>'DLR' as dlr,
        -- data::json->>'PR_PR' as pr_pr,
        -- data::json->>'FL_REAL' as fl_real,
        -- data::json->>'AUT_MY_ACC' as aut_my_acc,
        -- data::json->>'AUT_MY_CRF' as aut_my_crf,
        -- data::json->>'AUT_MY_MFO' as aut_my_mfo,
        -- data::json->>'AUT_MY_NAM' as aut_my_nam,
        -- data::json->>'AUT_CNTR_ACC' as aut_cntr_acc,
        -- data::json->>'AUT_CNTR_CRF' as aut_cntr_crf,
        -- data::json->>'AUT_CNTR_MFO' as aut_cntr_mfo,
        -- data::json->>'AUT_CNTR_NAM' as aut_cntr_nam,
        -- data::json->>'AUT_MY_MFO_CITY' as aut_my_mfo_city,
        -- data::json->>'AUT_MY_MFO_NAME' as aut_my_mfo_name,
        -- data::json->>'AUT_CNTR_MFO_CITY' as aut_cntr_mfo_city,
        -- data::json->>'TECHNICAL_TRANSACTION_ID' as technical_transaction_id
	from mazuria_pb_raw_transactions

),

deduplicated_cte as (

  {{ dbt_utils.deduplicate(
      relation='final',
      partition_by='transaction_id',
      order_by='transaction_timestamp desc',
     )
  }}

)
select * from deduplicated_cte
where transaction_id not in ('HS41Q0421K11OZP21042026125000', '4623156143', '4591939239', '4782225276', '4636638387', '4636630375', '4636636361', 'JBKLQ46ODKLZ9UP06042026112600', '4550364873', 'JBKLQ46ODKLZM0P06042026112600', 'JBKLQ9OOET677FP24092026152000C', 'JBKLQ8SOEM4JQAP28082026142500C', 'JBKLQ9SOETZ5JZP28092026204100C', 'JBKLQCLOFGDGZ1P21122026160000C')
