import { CancelRounded, SpeedRounded } from '@mui/icons-material'
import {
  Box,
  Button,
  CircularProgress,
  IconButton,
  Typography,
} from '@mui/material'
import type { MouseEvent } from 'react'
import { useTranslation } from 'react-i18next'

import {
  useSpeedTestActions,
  useSpeedTestRunning,
  useSpeedTestSnapshot,
} from '@/hooks/use-speed-test'

interface SpeedTestButtonProps {
  groupName?: string
  fontSize?: 'inherit' | 'small' | 'medium'
}

export const SpeedTestButton = ({
  groupName,
  fontSize = 'medium',
}: SpeedTestButtonProps) => {
  const { t } = useTranslation()
  const running = useSpeedTestRunning()
  const { runGroup, runAll, hasNodes } = useSpeedTestActions()
  const title = running
    ? t('proxies.page.speedTest.testing')
    : groupName
      ? t('proxies.page.speedTest.group')
      : t('proxies.page.speedTest.all')

  const handleClick = (event: MouseEvent<HTMLButtonElement>) => {
    event.preventDefault()
    event.stopPropagation()
    if (running) return
    if (groupName) runGroup(groupName)
    else runAll()
  }

  return (
    <IconButton
      size="small"
      color="inherit"
      title={title}
      disabled={running || !hasNodes}
      onClick={handleClick}
    >
      {running ? (
        <CircularProgress
          size={fontSize === 'inherit' ? 15 : 17}
          thickness={5}
          color="inherit"
        />
      ) : (
        <SpeedRounded fontSize={fontSize} />
      )}
    </IconButton>
  )
}

export const SpeedTestPagePanel = () => {
  const { t } = useTranslation()
  const snapshot = useSpeedTestSnapshot()
  const { runAll, cancel, hasNodes } = useSpeedTestActions()

  if (snapshot.running) {
    return (
      <Box sx={{ display: 'flex', alignItems: 'center', gap: 0.5 }}>
        <CircularProgress size={14} thickness={5} />
        <Typography
          variant="body2"
          color="text.secondary"
          sx={{
            fontVariantNumeric: 'tabular-nums',
            whiteSpace: 'nowrap',
          }}
        >
          {t('proxies.page.speedTest.running', {
            completed: snapshot.completed,
            total: snapshot.total,
          })}
        </Typography>
        <Button
          size="small"
          variant="outlined"
          color="inherit"
          startIcon={<CancelRounded fontSize="small" />}
          onClick={cancel}
          sx={{ whiteSpace: 'nowrap' }}
        >
          {t('proxies.page.speedTest.cancel')}
        </Button>
      </Box>
    )
  }

  return (
    <Button
      size="small"
      variant="outlined"
      startIcon={<SpeedRounded fontSize="small" />}
      disabled={!hasNodes}
      onClick={runAll}
      sx={{ whiteSpace: 'nowrap' }}
    >
      {t('proxies.page.speedTest.all')}
    </Button>
  )
}
