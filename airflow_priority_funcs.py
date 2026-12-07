"""مولّد تلقائياً — مكتبة airflow_priority لـ APL.

مكتبة airflow_priority للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية airflow_priority، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

AIRFLOW_PRIORITY_FUNCS = {
    "يرفلو_بريوريتي_بلوجين_عند_داج_شغّل_رونينج": "airflow_priority.plugin.on_dag_run_running",
    "يرفلو_بريوريتي_بلوجين_عند_داج_شغّل_سوكسيس": "airflow_priority.plugin.on_dag_run_success",
    "يرفلو_بريوريتي_بلوجين_عند_داج_شغّل_فيليد": "airflow_priority.plugin.on_dag_run_failed",
    "يرفلو_بريوريتي_بلوجين_يرفلو_بريوريتي_بلوجين": "airflow_priority.plugin.AirflowPriorityPlugin",
    "يرفلو_بريوريتي_بلوجينس_سلاك_سيند_متري": "airflow_priority.plugins.slack.send_metric",
    "يرفلو_بريوريتي_بلوجينس_سيمفوني_سيند_متري": "airflow_priority.plugins.symphony.send_metric",
    "يرفلو_بريوريتي_بلوجينس_يميل_سيند_متري": "airflow_priority.plugins.email.send_metric",
    "يرفلو_بريوريتي_تراكير_تراكير": "airflow_priority.tracker.Tracker",
    "يرفلو_بريوريتي_تراكير_تراكير_رونينج": "airflow_priority.tracker.Tracker.running",
    "يرفلو_بريوريتي_تراكير_تراكير_ريجيستير": "airflow_priority.tracker.Tracker.register",
    "يرفلو_بريوريتي_تراكير_تراكير_سوكسيس": "airflow_priority.tracker.Tracker.success",
    "يرفلو_بريوريتي_تراكير_تراكير_فيليد": "airflow_priority.tracker.Tracker.failed",
    "يرفلو_بريوريتي_كومون_جلب_شغّل_ديتيلس": "airflow_priority.common.get_run_details",
    "يرفلو_بريوريتي_كومون_فورمات_ميساج": "airflow_priority.common.format_message",
    "يرفلو_بريوريتي_كومون_يرفلو_بريوريتي_كونفيجوراتيون_خيار_نوت_فاوند": "airflow_priority.common.AirflowPriorityConfigurationOptionNotFound",
    "يرفلو_بريوريتي_كومون_يملك_بريوريتي_تاج": "airflow_priority.common.has_priority_tag",
    "يرفلو_بريوريتي_كونفيجوراتيون_أساس_أساس_كونفيجوراتيون": "airflow_priority.configuration.base.BaseConfiguration",
    "يرفلو_بريوريتي_كونفيجوراتيون_اوس_اوس_كونفيجوراتيون": "airflow_priority.configuration.aws.AwsConfiguration",
    "يرفلو_بريوريتي_كونفيجوراتيون_باجيردوتي_باجير_دوتي_كونفيجوراتيون": "airflow_priority.configuration.pagerduty.PagerDutyConfiguration",
    "يرفلو_بريوريتي_كونفيجوراتيون_بريوريتي_بريوريتي_كونفيجوراتيون": "airflow_priority.configuration.priority.PriorityConfiguration",
    "يرفلو_بريوريتي_كونفيجوراتيون_داتادوج_بيانات_دوج_كونفيجوراتيون": "airflow_priority.configuration.datadog.DataDogConfiguration",
    "يرفلو_بريوريتي_كونفيجوراتيون_ديسكورد_ديسكورد_كونفيجوراتيون": "airflow_priority.configuration.discord.DiscordConfiguration",
    "يرفلو_بريوريتي_كونفيجوراتيون_سلاك_سلاك_كونفيجوراتيون": "airflow_priority.configuration.slack.SlackConfiguration",
    "يرفلو_بريوريتي_كونفيجوراتيون_سيمفوني_سيمفوني_كونفيجوراتيون": "airflow_priority.configuration.symphony.SymphonyConfiguration",
    "يرفلو_بريوريتي_كونفيجوراتيون_لوجفير_لوجفير_كونفيجوراتيون": "airflow_priority.configuration.logfire.LogfireConfiguration",
    "يرفلو_بريوريتي_كونفيجوراتيون_نيوريليك_جديد_ريليك_كونفيجوراتيون": "airflow_priority.configuration.newrelic.NewRelicConfiguration",
    "يرفلو_بريوريتي_كونفيجوراتيون_وبسجيني_وبس_جيني_كونفيجوراتيون": "airflow_priority.configuration.opsgenie.OpsGenieConfiguration",
    "يرفلو_بريوريتي_كونفيجوراتيون_يميل_يميل_كونفيجوراتيون": "airflow_priority.configuration.email.EmailConfiguration",
}

AIRFLOW_PRIORITY_CONSTS = {
    "يرفلو_بريوريتي_بلوجينس_سلاك_CERT_NONE": "airflow_priority.plugins.slack.CERT_NONE",
    "يرفلو_بريوريتي_تراكير_TYPE_تشيكينج": "airflow_priority.tracker.TYPE_CHECKING",
    "يرفلو_بريوريتي_كومون_TYPE_تشيكينج": "airflow_priority.common.TYPE_CHECKING",
}

IMPORT_MODULES = ['airflow_priority', 'airflow_priority.common', 'airflow_priority.configuration.aws', 'airflow_priority.configuration.base', 'airflow_priority.configuration.datadog', 'airflow_priority.configuration.discord', 'airflow_priority.configuration.email', 'airflow_priority.configuration.logfire', 'airflow_priority.configuration.newrelic', 'airflow_priority.configuration.opsgenie', 'airflow_priority.configuration.pagerduty', 'airflow_priority.configuration.priority', 'airflow_priority.configuration.slack', 'airflow_priority.configuration.symphony', 'airflow_priority.plugin', 'airflow_priority.plugins.email', 'airflow_priority.plugins.slack', 'airflow_priority.plugins.symphony', 'airflow_priority.tracker']
IMPORT_CHECK = r"(?<![\w.])(?:airflow_priority)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

AIRFLOW_PRIORITY_HELP = [
    "# airflow_priority - مكتبة airflow_priority للغة APL",
]

_AIRFLOW_PRIORITY_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _airflow_priority_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in AIRFLOW_PRIORITY_CONSTS:
        return AIRFLOW_PRIORITY_CONSTS[word]
    if word in AIRFLOW_PRIORITY_FUNCS:
        return AIRFLOW_PRIORITY_FUNCS[word] + (open_paren or "")
    return match.group(0)


def AIRFLOW_PRIORITY_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _AIRFLOW_PRIORITY_TOKEN.sub(_airflow_priority_replace, text)
