Last updated: 2026-12-07

# مكتبة airflow_priority للغة APL

مكتبة airflow_priority للغة APL. كلمات عربية للغة APL تلف حزمة Python الحقيقية `airflow_priority`.

## التثبيت

```
عمار مكتبة تحميل airflow_priority
```

أو من داخل مشروعك:

```apl
استورد airflow_priority
```

## الاستخدام

المكتبة بتلف حزمة Python اسمها `airflow_priority`، فلازم تكون متسطبة:

```
pip install airflow-priority
```

## الكلمات اللي بتضيفها

**31 عنصراً عربياً** (الدوال: 28، الثوابت: 3).

| الكلمة | تقابل في Python | النوع |
|---|---|---|
| `يرفلو_بريوريتي_بلوجين_عند_داج_شغّل_رونينج` | `airflow_priority.plugin.on_dag_run_running` | دالة |
| `يرفلو_بريوريتي_بلوجين_عند_داج_شغّل_سوكسيس` | `airflow_priority.plugin.on_dag_run_success` | دالة |
| `يرفلو_بريوريتي_بلوجين_عند_داج_شغّل_فيليد` | `airflow_priority.plugin.on_dag_run_failed` | دالة |
| `يرفلو_بريوريتي_بلوجين_يرفلو_بريوريتي_بلوجين` | `airflow_priority.plugin.AirflowPriorityPlugin` | دالة |
| `يرفلو_بريوريتي_بلوجينس_سلاك_سيند_متري` | `airflow_priority.plugins.slack.send_metric` | دالة |
| `يرفلو_بريوريتي_بلوجينس_سيمفوني_سيند_متري` | `airflow_priority.plugins.symphony.send_metric` | دالة |
| `يرفلو_بريوريتي_بلوجينس_يميل_سيند_متري` | `airflow_priority.plugins.email.send_metric` | دالة |
| `يرفلو_بريوريتي_تراكير_تراكير` | `airflow_priority.tracker.Tracker` | دالة |
| `يرفلو_بريوريتي_تراكير_تراكير_رونينج` | `airflow_priority.tracker.Tracker.running` | دالة |
| `يرفلو_بريوريتي_تراكير_تراكير_ريجيستير` | `airflow_priority.tracker.Tracker.register` | دالة |
| `يرفلو_بريوريتي_تراكير_تراكير_سوكسيس` | `airflow_priority.tracker.Tracker.success` | دالة |
| `يرفلو_بريوريتي_تراكير_تراكير_فيليد` | `airflow_priority.tracker.Tracker.failed` | دالة |
| `يرفلو_بريوريتي_كومون_جلب_شغّل_ديتيلس` | `airflow_priority.common.get_run_details` | دالة |
| `يرفلو_بريوريتي_كومون_فورمات_ميساج` | `airflow_priority.common.format_message` | دالة |
| `يرفلو_بريوريتي_كومون_يرفلو_بريوريتي_كونفيجوراتيون_خيار_نوت_فاوند` | `airflow_priority.common.AirflowPriorityConfigurationOptionNotFound` | دالة |
| `يرفلو_بريوريتي_كومون_يملك_بريوريتي_تاج` | `airflow_priority.common.has_priority_tag` | دالة |
| `يرفلو_بريوريتي_كونفيجوراتيون_أساس_أساس_كونفيجوراتيون` | `airflow_priority.configuration.base.BaseConfiguration` | دالة |
| `يرفلو_بريوريتي_كونفيجوراتيون_اوس_اوس_كونفيجوراتيون` | `airflow_priority.configuration.aws.AwsConfiguration` | دالة |
| `يرفلو_بريوريتي_كونفيجوراتيون_باجيردوتي_باجير_دوتي_كونفيجوراتيون` | `airflow_priority.configuration.pagerduty.PagerDutyConfiguration` | دالة |
| `يرفلو_بريوريتي_كونفيجوراتيون_بريوريتي_بريوريتي_كونفيجوراتيون` | `airflow_priority.configuration.priority.PriorityConfiguration` | دالة |
| `يرفلو_بريوريتي_كونفيجوراتيون_داتادوج_بيانات_دوج_كونفيجوراتيون` | `airflow_priority.configuration.datadog.DataDogConfiguration` | دالة |
| `يرفلو_بريوريتي_كونفيجوراتيون_ديسكورد_ديسكورد_كونفيجوراتيون` | `airflow_priority.configuration.discord.DiscordConfiguration` | دالة |
| `يرفلو_بريوريتي_كونفيجوراتيون_سلاك_سلاك_كونفيجوراتيون` | `airflow_priority.configuration.slack.SlackConfiguration` | دالة |
| `يرفلو_بريوريتي_كونفيجوراتيون_سيمفوني_سيمفوني_كونفيجوراتيون` | `airflow_priority.configuration.symphony.SymphonyConfiguration` | دالة |
| `يرفلو_بريوريتي_كونفيجوراتيون_لوجفير_لوجفير_كونفيجوراتيون` | `airflow_priority.configuration.logfire.LogfireConfiguration` | دالة |
| `يرفلو_بريوريتي_كونفيجوراتيون_نيوريليك_جديد_ريليك_كونفيجوراتيون` | `airflow_priority.configuration.newrelic.NewRelicConfiguration` | دالة |
| `يرفلو_بريوريتي_كونفيجوراتيون_وبسجيني_وبس_جيني_كونفيجوراتيون` | `airflow_priority.configuration.opsgenie.OpsGenieConfiguration` | دالة |
| `يرفلو_بريوريتي_كونفيجوراتيون_يميل_يميل_كونفيجوراتيون` | `airflow_priority.configuration.email.EmailConfiguration` | دالة |
| `يرفلو_بريوريتي_بلوجينس_سلاك_CERT_NONE` | `airflow_priority.plugins.slack.CERT_NONE` | ثابت |
| `يرفلو_بريوريتي_تراكير_TYPE_تشيكينج` | `airflow_priority.tracker.TYPE_CHECKING` | ثابت |
| `يرفلو_بريوريتي_كومون_TYPE_تشيكينج` | `airflow_priority.common.TYPE_CHECKING` | ثابت |
