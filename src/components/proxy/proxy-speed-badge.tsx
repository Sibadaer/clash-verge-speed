import { Box, CircularProgress } from '@mui/material'
import { useTranslation } from 'react-i18next'

import { useProxySpeed } from '@/hooks/use-speed-test'
import { formatSpeed, formatSpeedDetail, isMeasuredSpeed } from '@/utils/speed'

interface Props {
  name: string
}

export const ProxySpeedBadge = ({ name }: Props) => {
  const { t } = useTranslation()
  const { testing, result } = useProxySpeed(name)

  if (testing) {
    return (
      <Box
        component="span"
        title={t('proxies.page.speedTest.testing')}
        sx={{
          display: 'inline-flex',
          alignItems: 'center',
          ml: 0.5,
          verticalAlign: 'middle',
          color: 'text.secondary',
        }}
      >
        <CircularProgress size={10} thickness={5} color="inherit" />
      </Box>
    )
  }

  if (!result) return null
  const measured = isMeasuredSpeed(result)
  const label = measured
    ? formatSpeed(result.speedBps)
    : t('proxies.page.speedTest.failed')
  const detail = measured ? formatSpeedDetail(result) : (result.error ?? label)

  return (
    <Box
      component="span"
      title={detail}
      sx={{
        display: 'inline-block',
        ml: 0.5,
        fontSize: 11,
        lineHeight: 1.5,
        fontVariantNumeric: 'tabular-nums',
        whiteSpace: 'nowrap',
        verticalAlign: 'middle',
        color: measured
          ? result.status === 'partial'
            ? 'warning.main'
            : 'success.main'
          : 'error.main',
      }}
    >
      {label}
    </Box>
  )
}
